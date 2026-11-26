// Copyright (c) 2025 ADBC Drivers Contributors
//
// This file has been modified from its original version, which is
// under the Apache License:
//
// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package clickzetta

import (
	"context"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/clickzetta/goclickzetta"
)

type connectionImpl struct {
	driverbase.ConnectionImplBase
	conn *goclickzetta.ClickzettaConn
	// escapeMode is how string literals the driver writes are escaped. It
	// follows the connection's cz.sql.string.literal.escape.mode parameter.
	escapeMode escapeMode
}

func (c *connectionImpl) Close(ctx context.Context) error {
	if c.conn == nil {
		return adbc.Error{
			Code: adbc.StatusInvalidState,
			Msg:  "connection already closed",
		}
	}
	conn := c.conn
	c.conn = nil
	if err := conn.Close(); err != nil {
		return adbc.Error{Code: adbc.StatusIO, Msg: "failed to close connection: " + err.Error()}
	}
	return nil
}

func (c *connectionImpl) NewStatement(ctx context.Context) (adbc.StatementWithContext, error) {
	if c.conn == nil {
		return nil, adbc.Error{Code: adbc.StatusInvalidState, Msg: "connection is nil"}
	}
	return &statementImpl{
		StatementImplBase: driverbase.NewStatementImplBase(&c.ConnectionImplBase, c.ErrorHelper),
		conn:              c,
		ingestOptions:     driverbase.NewBulkIngestOptions(),
	}, nil
}

func (c *connectionImpl) SetAutocommit(ctx context.Context, autocommit bool) error {
	if c.conn == nil {
		return adbc.Error{
			Code: adbc.StatusInvalidState,
			Msg:  "connection is nil",
		}
	}
	if !autocommit {
		return adbc.Error{
			Code: adbc.StatusNotImplemented,
			Msg:  "transactions are not supported",
		}
	}
	return nil
}

// CurrentNamespacer interface implementation
func (c *connectionImpl) GetCurrentCatalog(ctx context.Context) (string, error) {
	if c.conn == nil {
		return "", adbc.Error{Code: adbc.StatusInvalidState, Msg: "connection is nil"}
	}
	return c.conn.GetCatalog(), nil
}

func (c *connectionImpl) GetCurrentDbSchema(ctx context.Context) (string, error) {
	if c.conn == nil {
		return "", adbc.Error{Code: adbc.StatusInvalidState, Msg: "connection is nil"}
	}
	return c.conn.GetSchema(), nil
}

func (c *connectionImpl) SetCurrentCatalog(ctx context.Context, catalog string) error {
	if catalog == "" {
		return adbc.Error{
			Code: adbc.StatusInvalidArgument,
			Msg:  "catalog cannot be empty",
		}
	}
	if c.conn == nil {
		return adbc.Error{
			Code: adbc.StatusInvalidState,
			Msg:  "failed to set catalog: connection is nil",
		}
	}
	c.conn.SetCatalog(catalog)
	return nil
}

func (c *connectionImpl) SetCurrentDbSchema(ctx context.Context, schema string) error {
	if schema == "" {
		return adbc.Error{
			Code: adbc.StatusInvalidArgument,
			Msg:  "schema cannot be empty",
		}
	}
	if c.conn == nil {
		return adbc.Error{
			Code: adbc.StatusInvalidState,
			Msg:  "failed to set schema: connection is nil",
		}
	}
	c.conn.SetSchema(schema)
	return nil
}

// TableTypeLister interface implementation
func (c *connectionImpl) ListTableTypes(ctx context.Context) ([]string, error) {
	if c.conn == nil {
		return nil, adbc.Error{Code: adbc.StatusInvalidState, Msg: "connection is nil"}
	}
	return []string{"TABLE", "VIEW", "MATERIALIZED VIEW", "EXTERNAL TABLE", "DYNAMIC TABLE"}, nil
}

// PrepareDriverInfo implements driverbase.DriverInfoPreparer.
func (c *connectionImpl) PrepareDriverInfo(ctx context.Context, infoCodes []adbc.InfoCode) error {
	if c.conn == nil {
		return adbc.Error{Code: adbc.StatusInvalidState, Msg: "connection is nil"}
	}
	return nil
}
