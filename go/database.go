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
	"errors"
	"fmt"
	"strings"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/clickzetta/goclickzetta"
)

type databaseImpl struct {
	driverbase.DatabaseImplBase

	// Connection parameters
	cfg *goclickzetta.Config

	// Connection pool
	db           *goclickzetta.ClickzettaConn
	needsRefresh bool
}

func (d *databaseImpl) initializeConnectionPool(ctx context.Context) (*goclickzetta.ClickzettaConn, error) {
	driver := goclickzetta.ClickzettaDriver{}
	config := *d.cfg
	config.Service = normalizeServiceURL(config.Service, config.Protocol)
	db, err := driver.OpenWithConfig(ctx, config)
	if err != nil {
		return nil, adbc.Error{
			Code: adbc.StatusIO,
			Msg:  fmt.Sprintf("failed to open database: %v", err),
		}
	}

	// Test the connection
	conn := db.(*goclickzetta.ClickzettaConn)
	if err := conn.Ping(ctx); err != nil {
		if closeErr := db.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
		return nil, adbc.Error{
			Code: adbc.StatusInternal,
			Msg:  fmt.Sprintf("failed to ping database: %v", err),
		}
	}

	return conn, nil
}

func normalizeServiceURL(service, protocol string) string {
	service = strings.TrimRight(service, "/")
	if service == "" || strings.Contains(service, "://") {
		return service
	}
	protocol = strings.Trim(protocol, ":/")
	if protocol == "" {
		protocol = "https"
	}
	return protocol + "://" + service
}

func (d *databaseImpl) Open(ctx context.Context) (adbc.Connection, error) {
	ctx, span := driverbase.StartSpan(ctx, "databaseImpl.Open", d)
	defer driverbase.EndSpan(span, nil)

	// Re-initialize the connection pool if needed
	if d.needsRefresh || d.db == nil {
		conn, err := d.initializeConnectionPool(ctx)
		if err != nil {
			return nil, err
		}

		// Close the existing connection pool
		if d.db != nil {
			err = d.db.Close()
			if err != nil {
				return nil, err
			}
		}

		d.db = conn
		d.needsRefresh = false
	}

	c := &connectionImpl{
		ConnectionImplBase: driverbase.NewConnectionImplBase(&d.DatabaseImplBase),
		conn:               d.db,
		database:           d.cfg.Workspace,
		schema:             d.cfg.Schema,
	}

	adbcConnection := driverbase.NewConnectionBuilder(c).
		WithAutocommitSetter(c).
		WithCurrentNamespacer(c).
		WithDbObjectsEnumerator(c).
		WithConcurrency(1).
		WithTableTypeLister(c).
		WithDriverInfoPreparer(c).
		Connection()

	driverbase.SetOTelDriverInfoAttributes(d.DriverInfo, span)
	return adbcConnection, nil
}

func (d *databaseImpl) Close() error {
	defer func() {
		d.needsRefresh = true
		d.db = nil
	}()
	var err error
	if d.db != nil {
		err = errors.Join(err, d.db.Close())
	}
	err = errors.Join(err, d.DatabaseImplBase.Close())
	return err
}

func (d *databaseImpl) GetOption(key string) (string, error) {
	return d.DatabaseImplBase.GetOption(key)
}

func (d *databaseImpl) SetOptions(options map[string]string) error {
	// First check if URI is provided
	if uri, ok := options[adbc.OptionKeyURI]; ok {
		cfg, err := goclickzetta.ParseDSN(uri)
		if err != nil {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  fmt.Sprintf("failed to parse URI: %v", err),
			}
		}
		d.cfg = cfg
	}

	// Then apply individual options (can override URI values)
	for key, value := range options {
		if key == adbc.OptionKeyURI {
			continue // Already handled above
		}
		if err := d.SetOption(key, value); err != nil {
			return err
		}
	}
	return nil
}

func (d *databaseImpl) SetOption(key, value string) error {
	d.needsRefresh = true
	switch key {
	case OptionService:
		d.cfg.Service = value
	case OptionWorkspace:
		d.cfg.Workspace = value
	case OptionInstance:
		d.cfg.Instance = value
	case OptionVirtualCluster:
		d.cfg.VirtualCluster = value
	case OptionSchema:
		d.cfg.Schema = value
	case OptionProtocol:
		d.cfg.Protocol = value
	case OptionUsername:
		d.cfg.UserName = value
	case OptionPassword:
		d.cfg.Password = value
	default:
		return d.DatabaseImplBase.SetOption(key, value)
	}
	return nil
}
