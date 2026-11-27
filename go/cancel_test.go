// Copyright (c) 2025 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package clickzetta

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/clickzetta/goclickzetta"
)

// fakeLakehouse answers login, keeps every job RUNNING once running is set,
// and counts cancelJob requests.
type fakeLakehouse struct {
	running atomic.Bool
	cancels atomic.Int32
}

func (f *fakeLakehouse) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case strings.Contains(r.URL.Path, "login"):
		_, _ = w.Write([]byte(`{"data":{"token":"t"}}`))
	case strings.Contains(strings.ToLower(r.URL.Path), "cancel"):
		f.cancels.Add(1)
		_, _ = w.Write([]byte(`{}`))
	case f.running.Load():
		_, _ = w.Write([]byte(`{"status":{"state":"RUNNING"}}`))
	default:
		_, _ = w.Write([]byte(`{"status":{"state":"SUCCEED"},"resultSet":{"data":{"data":[]}}}`))
	}
}

func openFake(t *testing.T, url string) adbc.ConnectionWithContext {
	t.Helper()
	db, err := NewDriver(memory.DefaultAllocator).NewDatabaseWithContext(t.Context(), map[string]string{
		OptionProtocol:       "http",
		OptionService:        strings.TrimPrefix(url, "http://"),
		OptionWorkspace:      "w",
		OptionInstance:       "i",
		OptionVirtualCluster: "v",
		OptionUsername:       "u",
		OptionPassword:       "p",
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	cnxn, err := db.Open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cnxn.Close(context.Background()) })
	return cnxn
}

func TestContextDeadlineCancelsServerJob(t *testing.T) {
	fake := &fakeLakehouse{}
	server := httptest.NewServer(fake)
	defer server.Close()
	cnxn := openFake(t, server.URL)

	statement, err := cnxn.NewStatement(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = statement.Close(context.Background()) }()
	if err := statement.SetSqlQuery(t.Context(), "SELECT 1"); err != nil {
		t.Fatal(err)
	}

	fake.running.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if _, err := statement.ExecuteUpdate(ctx); err == nil {
		t.Fatal("query outlived its deadline")
	}
	if got := fake.cancels.Load(); got != 1 {
		t.Fatalf("cancelJob requests = %d, want 1", got)
	}

	// A finished query must not leave a cancel behind for the next one.
	fake.running.Store(false)
	if _, err := statement.ExecuteUpdate(context.Background()); err != nil {
		t.Fatalf("query after a cancelled one failed: %v", err)
	}
	if got := fake.cancels.Load(); got != 1 {
		t.Fatalf("cancelJob requests after a normal query = %d, want 1", got)
	}
}

func TestEscapeModeParsing(t *testing.T) {
	for value, want := range map[string]escapeMode{
		"": escapeBackslash, "backslash": escapeBackslash, "1": escapeBackslash,
		"quote_backslash": escapeBackslash, "3": escapeBackslash,
		"quote": escapeQuote, " QUOTE ": escapeQuote, "2": escapeQuote,
	} {
		if got, err := parseEscapeMode(value); err != nil || got != want {
			t.Errorf("parseEscapeMode(%q) = %v, %v; want %v", value, got, err, want)
		}
	}
	if _, err := parseEscapeMode("bogus"); err == nil {
		t.Error("parseEscapeMode accepted an unknown value")
	}

	quote := "quote"
	mode, err := connectionEscapeMode(&goclickzetta.Config{Params: map[string]*string{escapeModeParam: &quote}})
	if err != nil || mode != escapeQuote {
		t.Fatalf("connectionEscapeMode = %v, %v; want quote", mode, err)
	}
}

func TestStringLiteralsFollowEscapeMode(t *testing.T) {
	value := `it's C:\`
	if got, want := quoteString(value, escapeBackslash), `'it\'s C:\\'`; got != want {
		t.Errorf("backslash mode: got %s, want %s", got, want)
	}
	if got, want := quoteString(value, escapeQuote), `'it''s C:\'`; got != want {
		t.Errorf("quote mode: got %s, want %s", got, want)
	}

	// Under quote mode 'C:\' is a complete literal, so the ? after it is a
	// parameter; under backslash mode the literal is still open.
	query := `SELECT 'C:\', ?`
	if got := countPlaceholders(query, escapeQuote); got != 1 {
		t.Errorf("quote mode placeholders = %d, want 1", got)
	}
	if got := countPlaceholders(query, escapeBackslash); got != 0 {
		t.Errorf("backslash mode placeholders = %d, want 0", got)
	}
}

func TestInsertStatementsSplitBySize(t *testing.T) {
	prefix := "INSERT INTO t (a) VALUES "
	rows := []string{"(1)", "(2)", "(3)", "('" + strings.Repeat("x", 100) + "')", "(5)"}

	statements := insertStatements(prefix, rows, len(prefix)+len("(1), (2)"))
	want := []string{
		prefix + "(1), (2)",
		prefix + "(3)",
		prefix + rows[3], // larger than the limit on its own
		prefix + "(5)",
	}
	if strings.Join(statements, "\n") != strings.Join(want, "\n") {
		t.Fatalf("got %q\nwant %q", statements, want)
	}

	if got := insertStatements(prefix, rows[:3], 1<<20); len(got) != 1 {
		t.Fatalf("rows under the limit were split into %d statements", len(got))
	}
	if got := insertStatements(prefix, nil, 1<<20); len(got) != 0 {
		t.Fatalf("no rows produced %d statements", len(got))
	}
}
