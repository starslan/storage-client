package client

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"time"
)

const defaultTimeout = 5 * time.Second

// TCPClient sends raw commands to the storage TCP server.
type TCPClient struct {
	address string
}

func NewTCPClient(address string) *TCPClient {
	return &TCPClient{address: address}
}

func (c *TCPClient) Execute(rawCommand string) (string, error) {
	conn, err := net.DialTimeout("tcp", c.address, defaultTimeout)
	if err != nil {
		return "", fmt.Errorf("connect to %s: %w", c.address, err)
	}
	defer func() { _ = conn.Close() }()

	_ = conn.SetDeadline(time.Now().Add(defaultTimeout))

	if _, err := fmt.Fprintf(conn, "%s\n", rawCommand); err != nil {
		return "", fmt.Errorf("send command: %w", err)
	}

	reader := bufio.NewReader(conn)
	resp, err := reader.ReadString('\n')
	if err != nil {
		return "", fmt.Errorf("read response: %w", err)
	}

	return strings.TrimSpace(resp), nil
}
