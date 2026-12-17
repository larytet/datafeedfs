package main

import (
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
)

// The test binary stands in for the deployed datafeedfs-go: what the parser scripts and the node call on it is dispatched to run().
func TestMain(m *testing.M) {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "ingest", "remote-decode", "node-decode":
			if err := run(os.Args[1], os.Args[2:]); err != nil {
				log.Fatal(err)
			}
			os.Exit(0)
		}
	}
	os.Exit(m.Run())
}

func TestRemoteParseConfig(t *testing.T) {
	base := "[remote]\nssh_host = \"h\"\npcap_path = \"/p\"\n[parser]\ncommand = \"x.sh\"\n"
	config, err := ParseConfig([]byte(base), "c.toml")
	if err != nil || config.Feeds[0].remoteParseEnabled() || config.Feeds[0].remoteDir() != defaultRemoteDir {
		t.Fatalf("remote parse must default to off: %v", err)
	}
	config, err = ParseConfig([]byte(base+"[feeds.a]\n[feeds.b]\nremote_parse = true\nremote_dir = \"/opt/dfs\"\n"), "c.toml")
	if err != nil {
		t.Fatal(err)
	}
	if a, b := config.Feed("a"), config.Feed("b"); a.remoteParseEnabled() || !b.remoteParseEnabled() || b.remoteDir() != "/opt/dfs" {
		t.Fatalf("per-feed override: %+v %+v", a.Remote, b.Remote)
	}
	config, err = ParseConfig([]byte(strings.Replace(base, "[parser]", "remote_parse = true\n[parser]", 1)), "c.toml")
	if err != nil || !config.Feeds[0].remoteParseEnabled() {
		t.Fatalf("[remote] remote_parse = true: %v", err)
	}
}

// A day is served through a fake ssh (it runs the command in a "home" directory): the binaries are deployed once, the decoder runs "on the node",
// and the parquet is the same as the one made by decoding locally.
func TestRemoteParse(t *testing.T) {
	for _, tool := range []string{"gcc", "bash", "xz"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s is required", tool)
		}
	}
	dir := t.TempDir()
	home := filepath.Join(dir, "home")
	os.MkdirAll(home, 0o755)
	bin := filepath.Join(dir, "bin")
	os.MkdirAll(bin, 0o755)
	sshLog := filepath.Join(dir, "ssh.log")
	os.WriteFile(filepath.Join(bin, "ssh"), []byte("#!/bin/sh\necho \"$@\" >> \"$FAKE_SSH_LOG\"\nfor last; do :; done\ncd \"$FAKE_HOME\" && exec sh -c \"$last\"\n"), 0o755)
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("FAKE_HOME", home)
	t.Setenv("FAKE_SSH_LOG", sshLog)

	pcapDir := filepath.Join(dir, "pcaps", "2026", "11", "20")
	os.MkdirAll(pcapDir, 0o755)
	os.WriteFile(filepath.Join(pcapDir, "feed.pcap"), syntheticPcap(7), 0o644)
	if output, err := exec.Command("xz", "-f", filepath.Join(pcapDir, "feed.pcap")).CombinedOutput(); err != nil {
		t.Fatalf("xz: %v %s", err, output)
	}
	parser, _ := filepath.Abs(filepath.Join("..", "parsers", "parse_nasdaq_itch.sh"))
	setup := func(name, remoteParse string) *Store {
		text := fmt.Sprintf("[remote]\nssh_host = \"node\"\nssh_options = []\nremote_parse = %s\nremote_dir = \"deployed\"\npcap_path = %q\n[parser]\ncommand = %q\nenv = { DFS_PORT = \"30001\" }\n[cache]\ndir = %q\n[extract]\nbatch_window_seconds = 0.05\n",
			remoteParse, filepath.Join(dir, "pcaps", "{yyyy}", "{mm}", "{dd}", "feed.pcap.xz"), parser, filepath.Join(dir, name))
		config, err := ParseConfig([]byte(text), filepath.Join(dir, "c.toml"))
		if err != nil {
			t.Fatal(err)
		}
		store, err := NewStore(config)
		if err != nil {
			t.Fatal(err)
		}
		return store
	}
	check := func(store *Store) {
		t.Helper()
		if symbols, err := store.Symbols(""); err != nil || strings.Join(symbols, ",") != "AAA,BBB,CCC,DDD" {
			t.Fatalf("symbols %v err %v", symbols, err)
		}
		path, err := store.Request("", kindTick, "AAA", "2026-11-20").Wait()
		if err != nil {
			t.Fatal(err)
		}
		ticks, err := parquet.ReadFile[Tick](path)
		if err != nil || len(ticks) != len(expectedAAA) {
			t.Fatalf("AAA: %d ticks, err %v, want %d", len(ticks), err, len(expectedAAA))
		}
		for index, want := range expectedAAA {
			if got := ticks[index]; got.Event != want.event || !sameFloat(got.Bid, want.bid) || got.BidSize != want.bidSize || !sameFloat(got.Ask, want.ask) || got.TradeSize != want.tradeSize {
				t.Errorf("AAA row %d: got %+v want %+v", index, got, want)
			}
		}
	}
	countLog := func(text string) int {
		data, _ := os.ReadFile(sshLog)
		return strings.Count(string(data), text)
	}

	check(setup("remote", "true"))
	if countLog("node-decode --pcap") != 2 || countLog(" cat '") != 0 { // one list pass, one extract pass; the pcap itself never crosses ssh
		data, _ := os.ReadFile(sshLog)
		t.Fatalf("expected two node-decode calls and no cat of the pcap:\n%s", data)
	}
	if matches, _ := filepath.Glob(filepath.Join(home, "deployed", "*", "itch_tob")); len(matches) != 1 {
		t.Fatalf("deployed decoder: %v", matches)
	}
	if got := countLog("cat > "); got != 2 {
		t.Fatalf("binaries uploaded %d times, want 2 (one per file, once)", got)
	}

	os.Remove(sshLog)
	check(setup("local", "false"))
	if countLog("node-decode") != 0 || countLog(" cat '") != 2 {
		data, _ := os.ReadFile(sshLog)
		t.Fatalf("remote_parse = false must read the pcap over ssh:\n%s", data)
	}
}
