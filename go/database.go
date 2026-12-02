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
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/clickzetta/goclickzetta"
)

type databaseImpl struct {
	driverbase.DatabaseImplBase

	mu  sync.RWMutex
	cfg *goclickzetta.Config
}

func (d *databaseImpl) initializeConnection(ctx context.Context) (*goclickzetta.ClickzettaConn, error) {
	driver := goclickzetta.ClickzettaDriver{}
	d.mu.RLock()
	config := cloneConfig(d.cfg)
	d.mu.RUnlock()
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

func cloneConfig(config *goclickzetta.Config) goclickzetta.Config {
	cloned := *config
	if config.Params != nil {
		cloned.Params = make(map[string]*string, len(config.Params))
		for key, value := range config.Params {
			if value == nil {
				cloned.Params[key] = nil
				continue
			}
			clonedValue := *value
			cloned.Params[key] = &clonedValue
		}
	}
	return cloned
}

// redactedDSN renders the connection URI for GetOption: the password is left
// out so the value is safe to log, and parameters with no value are dropped
// because DSN dereferences every entry.
func redactedDSN(config *goclickzetta.Config) string {
	cloned := cloneConfig(config)
	cloned.Password = ""
	cloned.PAT = ""
	for key, value := range cloned.Params {
		if value == nil {
			delete(cloned.Params, key)
		}
	}
	return goclickzetta.DSN(&cloned)
}

// connectionEscapeMode reads the string-literal convention from the
// connection parameters, the same place goclickzetta reads it from.
func connectionEscapeMode(config *goclickzetta.Config) (escapeMode, error) {
	value := ""
	if config.Params != nil {
		if param, ok := config.Params[escapeModeParam]; ok && param != nil {
			value = *param
		}
	}
	return parseEscapeMode(value)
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

func (d *databaseImpl) Open(ctx context.Context) (adbc.ConnectionWithContext, error) {
	ctx, span := driverbase.StartSpan(ctx, "databaseImpl.Open", d)
	defer driverbase.EndSpan(span, nil)

	d.mu.RLock()
	mode, err := connectionEscapeMode(d.cfg)
	d.mu.RUnlock()
	if err != nil {
		return nil, adbc.Error{Code: adbc.StatusInvalidArgument, Msg: err.Error()}
	}

	conn, err := d.initializeConnection(ctx)
	if err != nil {
		return nil, err
	}

	c := &connectionImpl{
		ConnectionImplBase: driverbase.NewConnectionImplBase(&d.DatabaseImplBase),
		conn:               conn,
		escapeMode:         mode,
	}

	adbcConnection := driverbase.NewConnectionBuilder(c).
		WithAutocommitSetter(c).
		WithCurrentNamespacer(c).
		WithTableTypeLister(c).
		WithDriverInfoPreparer(c).
		Connection()

	driverbase.SetOTelDriverInfoAttributes(d.DriverInfo, span)
	return adbcConnection, nil
}

func (d *databaseImpl) Close(ctx context.Context) error {
	return d.DatabaseImplBase.Close(ctx)
}

func (d *databaseImpl) GetOption(ctx context.Context, key string) (string, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	switch key {
	case adbc.OptionKeyURI:
		return redactedDSN(d.cfg), nil
	case OptionService:
		return d.cfg.Service, nil
	case OptionWorkspace:
		return d.cfg.Workspace, nil
	case OptionInstance:
		return d.cfg.Instance, nil
	case OptionVirtualCluster:
		return d.cfg.VirtualCluster, nil
	case OptionSchema:
		return d.cfg.Schema, nil
	case OptionProtocol:
		return d.cfg.Protocol, nil
	case OptionUsername:
		return d.cfg.UserName, nil
	case OptionPassword:
		// Write-only: reading credentials back would let them leak into logs.
		return "", adbc.Error{Code: adbc.StatusNotFound, Msg: "option " + key + " is write-only"}
	case OptionPAT:
		// Write-only for the same reason as OptionPassword.
		return "", adbc.Error{Code: adbc.StatusNotFound, Msg: "option " + key + " is write-only"}
	default:
		return d.DatabaseImplBase.GetOption(ctx, key)
	}
}

func (d *databaseImpl) SetOptions(ctx context.Context, options map[string]string) error {
	// First check if URI is provided
	if uri, ok := options[adbc.OptionKeyURI]; ok {
		cfg, err := goclickzetta.ParseDSN(uri)
		if err != nil {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  fmt.Sprintf("failed to parse URI: %v", err),
			}
		}
		d.mu.Lock()
		d.cfg = cfg
		d.mu.Unlock()
	}

	// Then apply individual options (can override URI values)
	for key, value := range options {
		if key == adbc.OptionKeyURI {
			continue // Already handled above
		}
		if err := d.SetOption(ctx, key, value); err != nil {
			return err
		}
	}
	return nil
}

func (d *databaseImpl) SetOption(ctx context.Context, key, value string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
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
	case OptionPAT:
		d.cfg.PAT = value
	case OptionUsername:
		d.cfg.UserName = value
	case OptionPassword:
		d.cfg.Password = value
	default:
		return d.DatabaseImplBase.SetOption(ctx, key, value)
	}
	return nil
}
