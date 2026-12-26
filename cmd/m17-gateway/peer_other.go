//go:build !linux

package main

import "net"

// peerOf names the process at the other end of a connection; only Linux
// reports it.
func peerOf(net.Conn) string { return "" }
