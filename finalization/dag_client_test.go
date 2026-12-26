// Copyright 2026 Digital Clever Solution LLC
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package finalization

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	dagTypes "github.com/LFDT-Iguazu/iguazu-types/blockdag/types"
	"github.com/LFDT-Iguazu/iguazu-types/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newTestGwat starts an HTTP server that records the decoded JSON-RPC request
// and replies with status and body.
func newTestGwat(t *testing.T, status int, body string, got *map[string]json.RawMessage) *GwatClient {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, contentType, r.Header.Get("Content-Type"))
		raw, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		if got != nil {
			require.NoError(t, json.Unmarshal(raw, got))
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)

	c, err := NewGwatClient(srv.URL)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	return c
}

// listenIPC opens a unix socket in a short directory: t.TempDir may exceed the
// length limit of a socket path.
func listenIPC(t *testing.T) (net.Listener, string) {
	t.Helper()
	dir, err := os.MkdirTemp("", "gwat")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "gwat.ipc")
	l, err := net.Listen("unix", path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	return l, path
}

// newTestGwatIPC starts an IPC server that sends every decoded JSON-RPC request to
// the returned channel and replies with body. Like gwat, it keeps the connection
// open after the reply.
func newTestGwatIPC(t *testing.T, body string) (*GwatClient, <-chan map[string]json.RawMessage) {
	t.Helper()
	l, path := listenIPC(t)
	got := make(chan map[string]json.RawMessage, 10)
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				dec := json.NewDecoder(conn)
				for {
					var req map[string]json.RawMessage
					if dec.Decode(&req) != nil {
						return
					}
					got <- req
					_, _ = conn.Write([]byte(body + "\n"))
				}
			}()
		}
	}()

	c, err := NewGwatClient(path)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	return c, got
}

func TestNewGwatClient_Endpoint(t *testing.T) {
	for _, endpoint := range []string{"", "ws://localhost:8546", "localhost:8545", "127.0.0.1:8545", "unix://", "unix://tmp/gwat.ipc"} {
		_, err := NewGwatClient(endpoint)
		assert.Error(t, err, endpoint)
	}
	for endpoint, path := range map[string]string{
		"/tmp/gwat.ipc":        "/tmp/gwat.ipc",
		"data/gwat.ipc":        "data/gwat.ipc",
		"unix:///tmp/gwat.ipc": "/tmp/gwat.ipc",
	} {
		c, err := NewGwatClient(endpoint)
		require.NoError(t, err, endpoint)
		assert.True(t, c.ipc, endpoint)
		assert.Equal(t, path, c.endpoint)
	}
	c, err := NewGwatClient("http://localhost:8545")
	require.NoError(t, err)
	assert.False(t, c.ipc)
}

func TestIPC_ExecutionDagFinalize(t *testing.T) {
	c, got := newTestGwatIPC(t, `{"jsonrpc":"2.0","id":1,"result":{"lfSpine":"0x0000000000000000000000000000000000000000000000000000000000000011","cpEpoch":7}}`)
	params := &dagTypes.FinalizationParams{Spines: common.HashArray{common.HexToHash("0x44")}, SyncMode: dagTypes.HeadSync}
	wantParams, err := json.Marshal([]interface{}{params})
	require.NoError(t, err)

	// The second call checks that the client does not depend on the first connection.
	for _, id := range []string{"1", "2"} {
		res, err := c.ExecutionDagFinalize(context.Background(), params)
		require.NoError(t, err)
		require.NotNil(t, res.LFSpine)
		assert.Equal(t, common.HexToHash("0x11"), *res.LFSpine)
		require.NotNil(t, res.CpEpoch)
		assert.Equal(t, uint64(7), *res.CpEpoch)

		req := <-got
		assert.JSONEq(t, `"2.0"`, string(req["jsonrpc"]))
		assert.JSONEq(t, id, string(req["id"]))
		assert.JSONEq(t, `"dag_finalize"`, string(req["method"]))
		assert.JSONEq(t, string(wantParams), string(req["params"]))
	}
}

func TestIPC_RPCError(t *testing.T) {
	c, _ := newTestGwatIPC(t, `{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"method not found"}}`)
	_, err := c.ExecutionDagCoordinatedState(context.Background())
	require.ErrorContains(t, err, "method not found")
}

func TestIPC_NoSocket(t *testing.T) {
	c, err := NewGwatClient(filepath.Join(t.TempDir(), "none.ipc"))
	require.NoError(t, err)
	_, err = c.ExecutionDagCoordinatedState(context.Background())
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestIPC_ConnectionClosed(t *testing.T) {
	l, path := listenIPC(t)
	go func() {
		conn, err := l.Accept()
		if err != nil {
			return
		}
		_ = json.NewDecoder(conn).Decode(new(json.RawMessage))
		_ = conn.Close()
	}()
	c, err := NewGwatClient(path)
	require.NoError(t, err)
	_, err = c.ExecutionDagCoordinatedState(context.Background())
	require.ErrorIs(t, err, io.EOF)
}

func TestIPC_ContextCanceled(t *testing.T) {
	l, path := listenIPC(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		conn, err := l.Accept()
		if err != nil {
			return
		}
		t.Cleanup(func() { _ = conn.Close() })
		// Cancel after the request is received and never reply.
		_ = json.NewDecoder(conn).Decode(new(json.RawMessage))
		cancel()
	}()
	c, err := NewGwatClient(path)
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() {
		_, err := c.ExecutionDagCoordinatedState(ctx)
		done <- err
	}()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("call is not interrupted by context cancellation")
	}
}

func TestExecutionDagFinalize_Success(t *testing.T) {
	var got map[string]json.RawMessage
	c := newTestGwat(t, http.StatusOK,
		`{"jsonrpc":"2.0","id":1,"result":{"error":null,"lfSpine":"0x0000000000000000000000000000000000000000000000000000000000000011","cpEpoch":7,"cpRoot":"0x0000000000000000000000000000000000000000000000000000000000000022"}}`,
		&got)

	base := common.HexToHash("0x33")
	params := &dagTypes.FinalizationParams{
		Spines:    common.HashArray{common.HexToHash("0x44")},
		BaseSpine: &base,
		SyncMode:  dagTypes.HeadSync,
	}
	res, err := c.ExecutionDagFinalize(context.Background(), params)
	require.NoError(t, err)

	assert.JSONEq(t, `"2.0"`, string(got["jsonrpc"]))
	assert.JSONEq(t, `"dag_finalize"`, string(got["method"]))
	wantParams, err := json.Marshal([]interface{}{params})
	require.NoError(t, err)
	assert.JSONEq(t, string(wantParams), string(got["params"]))

	require.NotNil(t, res.LFSpine)
	assert.Equal(t, common.HexToHash("0x11"), *res.LFSpine)
	require.NotNil(t, res.CpEpoch)
	assert.Equal(t, uint64(7), *res.CpEpoch)
	require.NotNil(t, res.CpRoot)
	assert.Equal(t, common.HexToHash("0x22"), *res.CpRoot)
}

func TestExecutionDagFinalize_ResultError(t *testing.T) {
	c := newTestGwat(t, http.StatusOK, `{"jsonrpc":"2.0","id":1,"result":{"error":"boom"}}`, nil)
	res, err := c.ExecutionDagFinalize(context.Background(), &dagTypes.FinalizationParams{})
	require.ErrorContains(t, err, "dag_finalize: boom")
	require.NotNil(t, res)
}

func TestExecutionDagFinalize_RPCError(t *testing.T) {
	c := newTestGwat(t, http.StatusOK, `{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"method not found"}}`, nil)
	res, err := c.ExecutionDagFinalize(context.Background(), &dagTypes.FinalizationParams{})
	require.ErrorContains(t, err, "method not found")
	assert.Nil(t, res)
}

func TestExecutionDagFinalize_NoResult(t *testing.T) {
	c := newTestGwat(t, http.StatusOK, `{"jsonrpc":"2.0","id":1}`, nil)
	_, err := c.ExecutionDagFinalize(context.Background(), &dagTypes.FinalizationParams{})
	require.ErrorIs(t, err, ErrNoResult)
}

func TestExecutionDagFinalize_HTTPStatusError(t *testing.T) {
	c := newTestGwat(t, http.StatusServiceUnavailable, "unavailable", nil)
	_, err := c.ExecutionDagFinalize(context.Background(), &dagTypes.FinalizationParams{})
	require.ErrorContains(t, err, "503")
}

func TestExecutionDagCoordinatedState_SendsEmptyParams(t *testing.T) {
	var got map[string]json.RawMessage
	c := newTestGwat(t, http.StatusOK, `{"jsonrpc":"2.0","id":1,"result":{"cpEpoch":3}}`, &got)
	res, err := c.ExecutionDagCoordinatedState(context.Background())
	require.NoError(t, err)

	assert.JSONEq(t, `"dag_coordinatedState"`, string(got["method"]))
	assert.JSONEq(t, `[]`, string(got["params"]))
	require.NotNil(t, res.CpEpoch)
	assert.Equal(t, uint64(3), *res.CpEpoch)
}
