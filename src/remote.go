package main

// Remote parse: the decompressor and the C decoder run on the node that holds the pcap files, and only the decoder's records cross the link.
//
// The compiled Go binary is the deployment unit. On the first pass of a feed datafeedfs copies itself and the decoder (parsers/itch_tob) to the node,
// into <remote_dir>/<hash of both>/, and runs `datafeedfs-go node-decode` there over ssh. `remote-decode` is the local client of that, which the bundled
// parser scripts call instead of `decompress | itch_tob` when they see DFS_REMOTE. Anything that cannot be done (other CPU architecture, no
// decoder next to the parser, upload failed, the node cannot run the decoder) falls back to reading the pcap over ssh and decoding locally.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	defaultRemoteDir    = ".cache/datafeedfs-remote" // relative to the home directory of the ssh user on the node
	remoteRetryAfter    = 5 * time.Minute            // a failed deployment is tried again after this long; passes in between decode locally
	remoteMarker        = "DFS_REMOTE"               // a parser script that mentions this handles remote decoding (see the parser contract)
	remoteDeployTimeout = 3 * time.Minute
)

// remoteState is the deployment of one feed's code on its node.
type remoteState struct {
	mutex    sync.Mutex
	dir      string // the deployed directory on the node; empty until deployed
	failedAt time.Time
	reason   string
}

// remoteParseEnabled: remote_parse defaults to false.
func (feed *Feed) remoteParseEnabled() bool {
	return feed.Remote.RemoteParse != nil && *feed.Remote.RemoteParse
}

func (feed *Feed) remoteDir() string {
	if feed.Remote.RemoteDir != "" {
		return feed.Remote.RemoteDir
	}
	return defaultRemoteDir
}

// sshArguments is the ssh command line without the remote command: options then host.
func (feed *Feed) sshArguments() []string {
	return append(append([]string{}, feed.Remote.SSHOptions...), feed.Remote.SSHHost)
}

// parserHandlesRemote reports whether the parser command is a script (or program) that mentions DFS_REMOTE.
func parserHandlesRemote(command []string) bool {
	if len(command) == 0 {
		return false
	}
	data, err := os.ReadFile(command[0])
	return err == nil && bytes.Contains(data, []byte(remoteMarker))
}

// remoteDecoder returns the directory on the node to decode in, deploying first if needed. ok is false when this pass decodes locally.
func (feed *feedState) remoteDecoder() (string, bool) {
	if feed.Remote.SSHHost == "" || !feed.remoteParseEnabled() || !parserHandlesRemote(feed.Parser.Command) {
		return "", false
	}
	feed.remote.mutex.Lock()
	defer feed.remote.mutex.Unlock()
	if feed.remote.dir != "" {
		return feed.remote.dir, true
	}
	if !feed.remote.failedAt.IsZero() && time.Since(feed.remote.failedAt) < remoteRetryAfter {
		return "", false
	}
	dir, err := feed.deployRemote()
	if err != nil {
		feed.remote.failedAt, feed.remote.reason = time.Now(), err.Error()
		log.Printf("feed %q: remote parse unavailable, decoding locally (retry in %s): %v", feed.Name, remoteRetryAfter, err)
		return "", false
	}
	feed.remote.dir, feed.remote.failedAt, feed.remote.reason = dir, time.Time{}, ""
	log.Printf("feed %q: decoding on %s in %s", feed.Name, feed.Remote.SSHHost, dir)
	return dir, true
}

// ssh runs a command on the node with stdin as given and returns its stdout.
func (feed *feedState) ssh(ctx context.Context, command string, stdin io.Reader) ([]byte, error) {
	run := exec.CommandContext(ctx, "ssh", append(feed.sshArguments(), command)...)
	run.Stdin = stdin
	var stdout, stderr bytes.Buffer
	run.Stdout, run.Stderr = &stdout, &stderr
	if err := run.Run(); err != nil {
		return stdout.Bytes(), fmt.Errorf("ssh %s %q: %v: %s", feed.Remote.SSHHost, command, err, strings.TrimSpace(stderr.String()))
	}
	return stdout.Bytes(), nil
}

func fileHash(hash io.Writer, file string) error {
	data, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	_, err = hash.Write(data)
	return err
}

// deployRemote copies the running binary and the decoder to the node (unless the same pair is already there) and checks that the node can run them.
func (feed *feedState) deployRemote() (string, error) {
	self, err := os.Executable()
	if err != nil {
		return "", err
	}
	decoder := filepath.Join(filepath.Dir(feed.Parser.Command[0]), "itch_tob")
	if _, err := os.Stat(decoder); err != nil { // the parser script builds it on first use; a static one runs on any node
		source := decoder + ".c"
		if output, err := exec.Command("gcc", "-O2", "-static", "-o", decoder, source).CombinedOutput(); err != nil {
			if output, err = exec.Command("gcc", "-O2", "-o", decoder, source).CombinedOutput(); err != nil {
				return "", fmt.Errorf("the decoder %s is missing and cannot be built: %v: %s", decoder, err, output)
			}
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), remoteDeployTimeout)
	defer cancel()

	// the node must be the same OS and CPU as this machine: the binaries are copied, not built there
	output, err := feed.ssh(ctx, "uname -sm", nil)
	if err != nil {
		return "", err
	}
	fields := strings.Fields(string(output))
	if len(fields) != 2 || fields[0] != "Linux" || runtime.GOOS != "linux" || map[string]string{"x86_64": "amd64", "aarch64": "arm64", "arm64": "arm64"}[fields[1]] != runtime.GOARCH {
		return "", fmt.Errorf("the node is %q, this machine is %s/%s: binaries cannot be copied", strings.TrimSpace(string(output)), runtime.GOOS, runtime.GOARCH)
	}

	hash := sha256.New()
	for _, file := range []string{self, decoder} {
		if err := fileHash(hash, file); err != nil {
			return "", err
		}
	}
	dir := path.Join(feed.remoteDir(), hex.EncodeToString(hash.Sum(nil))[:16])
	check := shellQuote(path.Join(dir, "datafeedfs-go")) + " node-decode --check"
	if _, err := feed.ssh(ctx, check, nil); err == nil {
		return dir, nil // deployed by an earlier run
	}
	for _, item := range []struct{ local, name string }{{self, "datafeedfs-go"}, {decoder, "itch_tob"}} {
		file, err := os.Open(item.local)
		if err != nil {
			return "", err
		}
		target := shellQuote(path.Join(dir, item.name))
		command := fmt.Sprintf("mkdir -p %s && cat > %s.part.$$ && chmod 755 %s.part.$$ && mv %s.part.$$ %s", shellQuote(dir), target, target, target, target)
		_, err = feed.ssh(ctx, command, file)
		file.Close()
		if err != nil {
			return "", err
		}
	}
	if _, err := feed.ssh(ctx, check, nil); err != nil {
		return "", fmt.Errorf("the node cannot run the deployed decoder (an old libc? build itch_tob with gcc -static): %w", err)
	}
	// old deployments of this tool, so that upgrades do not pile up on the node
	cleanup := fmt.Sprintf("find %s -mindepth 1 -maxdepth 1 -type d ! -name %s -mtime +7 -exec rm -rf {} + 2>/dev/null; true", shellQuote(feed.remoteDir()), shellQuote(path.Base(dir)))
	_, _ = feed.ssh(ctx, cleanup, nil)
	return dir, nil
}

// remoteEnvironment is what the parser script needs to decode on the node: see `remote-decode`.
func (feed *feedState) remoteEnvironment(dir, pcap string) []string {
	executable, _ := os.Executable()
	return []string{"DFS_REMOTE=1", "DFS_SELF=" + executable, "DFS_REMOTE_SSH=" + strings.Join(feed.sshArguments(), "\n"), "DFS_REMOTE_DIR=" + dir, "DFS_PCAP=" + pcap}
}

// ----- remote-decode: runs here, called by the parser script ----------------------------------------------------------------

// remoteDecode runs `node-decode` on the node over ssh: stdout is the decoder's output. The symbols file is sent on stdin.
// Usage: remote-decode [--symbols-file FILE] -- DECODER_ARGUMENTS...  (environment: DFS_REMOTE_SSH, DFS_REMOTE_DIR, DFS_PCAP)
func remoteDecode(arguments []string) error {
	flags := flag.NewFlagSet("remote-decode", flag.ExitOnError)
	symbolsFile := flags.String("symbols-file", "", "file with the symbols to keep, one per line")
	flags.Parse(arguments)
	sshArguments := strings.Split(os.Getenv("DFS_REMOTE_SSH"), "\n")
	dir, pcap := os.Getenv("DFS_REMOTE_DIR"), os.Getenv("DFS_PCAP")
	if len(sshArguments) < 1 || sshArguments[len(sshArguments)-1] == "" || dir == "" || pcap == "" {
		return errors.New("remote-decode needs DFS_REMOTE_SSH, DFS_REMOTE_DIR and DFS_PCAP (it is called by the parser script)")
	}
	command := "nice -n 10 " + shellQuote(path.Join(dir, "datafeedfs-go")) + " node-decode --pcap " + shellQuote(pcap) // nice: the node is a capture machine
	if *symbolsFile != "" {
		command += " --symbols-stdin"
	}
	command += " --"
	for _, argument := range flags.Args() {
		command += " " + shellQuote(argument)
	}
	run := exec.Command("ssh", append(sshArguments, command)...)
	run.Stdout, run.Stderr = os.Stdout, os.Stderr
	if *symbolsFile != "" {
		file, err := os.Open(*symbolsFile)
		if err != nil {
			return err
		}
		defer file.Close()
		run.Stdin = file
	}
	return exitWith(run.Run())
}

// exitWith makes the process exit with the status of a failed child, so that the parser script sees the same code.
func exitWith(err error) error {
	var exit *exec.ExitError
	if errors.As(err, &exit) && exit.ExitCode() > 0 {
		os.Exit(exit.ExitCode())
	}
	return err
}

// ----- node-decode: runs on the node ----------------------------------------------------------------------------------------

func hasArgument(arguments []string, names ...string) bool {
	for _, argument := range arguments {
		for _, name := range names {
			if argument == name {
				return true
			}
		}
	}
	return false
}

// decompressorFor picks the decompressor of a pcap by its file name; nil means the file is read as it is.
func decompressorFor(name string) []string {
	switch {
	case strings.HasSuffix(name, ".xz"):
		return []string{"xz", "-dc", "-T0"}
	case strings.HasSuffix(name, ".zst"):
		return []string{"zstd", "-dc"}
	case strings.HasSuffix(name, ".gz"):
		return []string{"gzip", "-dc"}
	}
	return nil
}

// nodeDecode is `decompress < pcap | itch_tob ARGS` with the decoder found next to this executable.
// Usage: node-decode --check | node-decode --pcap FILE [--symbols-stdin] -- ITCH_TOB_ARGS...
func nodeDecode(arguments []string) error {
	flags := flag.NewFlagSet("node-decode", flag.ExitOnError)
	pcap := flags.String("pcap", "", "pcap file on this machine")
	symbolsStdin := flags.Bool("symbols-stdin", false, "read the symbols to keep from stdin (one per line) instead of a file")
	check := flags.Bool("check", false, "exit 0 when the decoder next to this binary runs")
	flags.Parse(arguments)
	self, err := os.Executable()
	if err != nil {
		return err
	}
	decoder := filepath.Join(filepath.Dir(self), "itch_tob")
	if *check { // a pcap with a header and no packets
		header := []byte{0xd4, 0xc3, 0xb2, 0xa1, 2, 0, 4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 0, 0, 1, 0, 0, 0}
		run := exec.Command(decoder, "--list-symbols")
		run.Stdin = bytes.NewReader(header)
		return run.Run()
	}
	if *pcap == "" {
		return errors.New("node-decode --pcap FILE [--symbols-stdin] -- DECODER_ARGUMENTS")
	}
	decoderArguments := flags.Args()
	if *symbolsStdin {
		symbols, err := io.ReadAll(os.Stdin)
		if err != nil {
			return err
		}
		file, err := os.CreateTemp("", "datafeedfs-symbols-*")
		if err != nil {
			return err
		}
		defer os.Remove(file.Name())
		if _, err := file.Write(symbols); err != nil {
			return err
		}
		file.Close()
		decoderArguments = append([]string{"--symbols-file", file.Name()}, decoderArguments...)
	}
	input, err := os.Open(*pcap)
	if err != nil {
		return err
	}
	defer input.Close()

	runtime.LockOSThread() // see dieWithParent
	decode := exec.Command(decoder, decoderArguments...)
	dieWithParent(decode)
	decode.Stdout, decode.Stderr = os.Stdout, os.Stderr
	var decompress *exec.Cmd
	if command := decompressorFor(*pcap); command == nil {
		decode.Stdin = input
	} else {
		reader, writer, err := os.Pipe()
		if err != nil {
			return err
		}
		decompress = exec.Command(command[0], command[1:]...)
		dieWithParent(decompress)
		decompress.Stdin, decompress.Stdout, decompress.Stderr = input, writer, os.Stderr
		decode.Stdin = reader
		if err := decompress.Start(); err != nil {
			return err
		}
		writer.Close()
		defer reader.Close()
	}
	if err := decode.Start(); err != nil {
		if decompress != nil {
			_ = decompress.Process.Kill()
			_ = decompress.Wait()
		}
		return err
	}
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGHUP, syscall.SIGTERM)
	go func() { // the ssh connection went away: stop both stages
		<-signals
		_ = decode.Process.Kill()
		if decompress != nil {
			_ = decompress.Process.Kill()
		}
	}()
	decodeErr := decode.Wait()
	if decompress == nil {
		return exitWith(decodeErr)
	}
	// the decoder stops before the end of the pcap for --list-symbols and --stop-at, and the decompressor then dies on a broken pipe: that is expected
	early := hasArgument(decoderArguments, "--list-symbols", "--stop-at")
	finished := make(chan error, 1)
	go func() { finished <- decompress.Wait() }()
	var decompressErr error
	select {
	case decompressErr = <-finished:
	case <-time.After(5 * time.Second):
		_ = decompress.Process.Kill()
		<-finished
		decompressErr = nil
	}
	if decodeErr != nil {
		return exitWith(decodeErr)
	}
	if decompressErr != nil && !early {
		return fmt.Errorf("%s: %v", decompressorFor(*pcap)[0], decompressErr)
	}
	return nil
}
