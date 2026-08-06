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
	"strings"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/clickzetta/goclickzetta"
)

type connectionImpl struct {
	driverbase.ConnectionImplBase

	// Connection settings
	database string
	schema   string

	// Database connection
	conn *goclickzetta.ClickzettaConn
}

func (c *connectionImpl) Close() error {
	if c.conn == nil {
		return adbc.Error{
			Code: adbc.StatusInvalidState,
			Msg:  "connection already closed",
		}
	}
	c.conn = nil
	return nil
}

func (c *connectionImpl) NewStatement() (adbc.Statement, error) {
	return &statementImpl{
		StatementImplBase: driverbase.NewStatementImplBase(&c.ConnectionImplBase, c.ErrorHelper),
		conn:              c,
		ingestOptions:     driverbase.NewBulkIngestOptions(),
	}, nil
}

func (c *connectionImpl) SetAutocommit(autocommit bool) error {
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
func (c *connectionImpl) GetCurrentCatalog() (string, error) {
	return c.conn.GetCatalog(), nil
}

func (c *connectionImpl) GetCurrentDbSchema() (string, error) {
	return c.schema, nil
}

func (c *connectionImpl) SetCurrentCatalog(catalog string) error {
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
	escapedCatalog := strings.ReplaceAll(catalog, "`", "``")
	c.conn.SetCatalog(escapedCatalog)
	return nil
}

func (c *connectionImpl) SetCurrentDbSchema(schema string) error {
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
	escapedSchema := strings.ReplaceAll(schema, "`", "``")
	c.conn.SetSchema(escapedSchema)
	c.schema = schema
	return nil
}

// TableTypeLister interface implementation
func (c *connectionImpl) ListTableTypes(ctx context.Context) ([]string, error) {
	return []string{"TABLE", "VIEW", "MATERIALIZED VIEW", "EXTERNAL TABLE", "DYNAMIC TABLE"}, nil
}

// PrepareDriverInfo implements driverbase.DriverInfoPreparer.
func (c *connectionImpl) PrepareDriverInfo(ctx context.Context, infoCodes []adbc.InfoCode) error {
	return nil
}
