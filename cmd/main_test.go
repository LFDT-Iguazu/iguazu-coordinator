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

package main

import (
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v2"
)

func TestRun_InvalidGwatEndpoint(t *testing.T) {
	f := *flagGwatEndpoint // the flag keeps its state between runs
	app := &cli.App{
		Flags:  []cli.Flag{flagCoordinatorGRPC, &f, flagLogLevel},
		Action: run,
	}
	err := app.Run([]string{"iguazu-coordinator", "--gwat-endpoint", "ws://localhost:8546"})
	require.ErrorContains(t, err, `unsupported scheme "ws"`)
}

func TestFlagGwatEndpoint(t *testing.T) {
	const ipc = "/data/gwat.ipc"
	tests := []struct {
		name string
		args []string
		env  map[string]string
		want string // empty if the endpoint is missing
	}{
		{name: "flag", args: []string{"--gwat-endpoint", ipc}, want: ipc},
		{name: "old flag", args: []string{"--gwat-http", ipc}, want: ipc},
		{name: "env", env: map[string]string{"WF_GWAT_ENDPOINT": ipc}, want: ipc},
		{name: "old env", env: map[string]string{"WF_GWAT_HTTP": ipc}, want: ipc},
		{name: "new env wins", env: map[string]string{"WF_GWAT_ENDPOINT": ipc, "WF_GWAT_HTTP": "http://old"}, want: ipc},
		{name: "missing"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for k, v := range tt.env {
				t.Setenv(k, v)
			}
			f := *flagGwatEndpoint // the flag keeps its state between runs
			var got string
			app := &cli.App{
				Flags:     []cli.Flag{&f},
				Writer:    io.Discard,
				ErrWriter: io.Discard,
				Action: func(c *cli.Context) error {
					got = c.String(flagGwatEndpoint.Name)
					return nil
				},
			}
			err := app.Run(append([]string{"iguazu-coordinator"}, tt.args...))
			if tt.want == "" {
				require.ErrorContains(t, err, "gwat-endpoint")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
