package redis

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"
)

type StreamEntry struct {
	ID     string
	Fields map[string]string
}

type Config struct {
	Addr    string
	Timeout time.Duration
}

type Client struct {
	cfg Config
}

func NewClient(cfg Config) *Client {
	if cfg.Timeout == 0 {
		cfg.Timeout = 3 * time.Second
	}
	return &Client{cfg: cfg}
}

func (c *Client) Do(ctx context.Context, args ...string) (any, error) {
	if len(args) == 0 {
		return nil, errors.New("redis command is empty")
	}

	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", c.cfg.Addr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	deadline := time.Now().Add(c.cfg.Timeout)
	if requestDeadline, ok := ctx.Deadline(); ok {
		deadline = requestDeadline
	}
	_ = conn.SetDeadline(deadline)

	if _, err := conn.Write(encodeCommand(args)); err != nil {
		return nil, err
	}

	reader := bufio.NewReader(conn)
	return readRESP(reader)
}

func encodeCommand(args []string) []byte {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "*%d\r\n", len(args))
	for _, arg := range args {
		fmt.Fprintf(&buf, "$%d\r\n%s\r\n", len(arg), arg)
	}
	return buf.Bytes()
}

func readRESP(reader *bufio.Reader) (any, error) {
	prefix, err := reader.ReadByte()
	if err != nil {
		return nil, err
	}

	switch prefix {
	case '+':
		return readLine(reader)
	case '-':
		line, err := readLine(reader)
		if err != nil {
			return nil, err
		}
		return nil, errors.New(line)
	case ':':
		line, err := readLine(reader)
		if err != nil {
			return nil, err
		}
		return strconv.ParseInt(line, 10, 64)
	case '$':
		line, err := readLine(reader)
		if err != nil {
			return nil, err
		}
		size, err := strconv.Atoi(line)
		if err != nil {
			return nil, err
		}
		if size == -1 {
			return nil, nil
		}
		data := make([]byte, size+2)
		if _, err := io.ReadFull(reader, data); err != nil {
			return nil, err
		}
		return string(data[:size]), nil
	case '*':
		line, err := readLine(reader)
		if err != nil {
			return nil, err
		}
		size, err := strconv.Atoi(line)
		if err != nil {
			return nil, err
		}
		if size == -1 {
			return nil, nil
		}
		values := make([]any, 0, size)
		for i := 0; i < size; i++ {
			value, err := readRESP(reader)
			if err != nil {
				return nil, err
			}
			values = append(values, value)
		}
		return values, nil
	default:
		return nil, fmt.Errorf("unexpected redis response prefix %q", prefix)
	}
}

func readLine(reader *bufio.Reader) (string, error) {
	line, err := reader.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r"), nil
}

func StringMap(value any) (map[string]string, error) {
	items, ok := value.([]any)
	if !ok {
		return nil, fmt.Errorf("expected redis array, got %T", value)
	}
	if len(items)%2 != 0 {
		return nil, errors.New("redis hash response has odd field count")
	}

	result := make(map[string]string, len(items)/2)
	for i := 0; i < len(items); i += 2 {
		key, ok := items[i].(string)
		if !ok {
			return nil, fmt.Errorf("expected hash field string, got %T", items[i])
		}
		value, ok := items[i+1].(string)
		if !ok {
			return nil, fmt.Errorf("expected hash value string, got %T", items[i+1])
		}
		result[key] = value
	}
	return result, nil
}

func StreamEntries(value any) ([]StreamEntry, error) {
	streams, ok := value.([]any)
	if !ok {
		return nil, fmt.Errorf("expected redis array, got %T", value)
	}
	if len(streams) == 0 {
		return nil, nil
	}

	var entries []StreamEntry
	for _, rawStream := range streams {
		stream, ok := rawStream.([]any)
		if !ok || len(stream) != 2 {
			return nil, fmt.Errorf("unexpected stream payload shape %T", rawStream)
		}

		rawEntries, ok := stream[1].([]any)
		if !ok {
			return nil, fmt.Errorf("expected stream entries array, got %T", stream[1])
		}

		for _, rawEntry := range rawEntries {
			entry, ok := rawEntry.([]any)
			if !ok || len(entry) != 2 {
				return nil, fmt.Errorf("unexpected stream entry shape %T", rawEntry)
			}

			id, ok := entry[0].(string)
			if !ok {
				return nil, fmt.Errorf("expected entry id string, got %T", entry[0])
			}

			fields, err := StringMap(entry[1])
			if err != nil {
				return nil, err
			}

			entries = append(entries, StreamEntry{
				ID:     id,
				Fields: fields,
			})
		}
	}

	return entries, nil
}
