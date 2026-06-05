// kvcli reads and writes keys.
//
//	kvcli -addr 127.0.0.1:7001 put greeting hello
//	kvcli -addr 127.0.0.1:7001 get greeting
package main

import (
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"time"

	"kvstore/protocol"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:7001", "server address")
	flag.Parse()

	args := flag.Args()
	switch {
	case len(args) == 3 && args[0] == "put":
		if _, err := call(*addr, protocol.Request{Op: protocol.OpPut, Key: args[1], Value: args[2]}); err != nil {
			fail(err)
		}
		fmt.Println("OK")
	case len(args) == 2 && args[0] == "get":
		resp, err := call(*addr, protocol.Request{Op: protocol.OpGet, Key: args[1]})
		if err != nil {
			fail(err)
		}
		if !resp.Found {
			fmt.Println("(not found)")
			os.Exit(1)
		}
		fmt.Println(resp.Value)
	default:
		fmt.Fprintln(os.Stderr, "usage: kvcli -addr host:port put <key> <value> | get <key>")
		os.Exit(2)
	}
}

func call(addr string, req protocol.Request) (protocol.Response, error) {
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		return protocol.Response{}, err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(time.Second))
	if err := protocol.Write(conn, req); err != nil {
		return protocol.Response{}, err
	}
	var resp protocol.Response
	if err := protocol.Read(conn, &resp); err != nil {
		return protocol.Response{}, err
	}
	if resp.Err != "" {
		return resp, errors.New(resp.Err)
	}
	return resp, nil
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}
