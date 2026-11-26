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

// Package clickzetta is an ADBC Driver Implementation for ClickZetta
// using the underlying database connection.
//
// It can be used to register a driver for database/sql by importing
// github.com/apache/arrow-adbc/go/adbc/sqldriver and running:
//
//	sql.Register("clickzetta", sqldriver.Driver{Driver: clickzetta.NewDriver(memory.DefaultAllocator)})
package clickzetta

import (
	"context"
	"runtime/debug"
	"strings"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/clickzetta/goclickzetta"
)

const (
	// Connection options
	OptionService        = "adbc.clickzetta.service"
	OptionWorkspace      = "adbc.clickzetta.workspace"
	OptionInstance       = "adbc.clickzetta.instance"
	OptionVirtualCluster = "adbc.clickzetta.vcluster"
	OptionSchema         = "adbc.clickzetta.schema"
	OptionProtocol       = "adbc.clickzetta.protocol"
	OptionUsername       = adbc.OptionKeyUsername
	OptionPassword       = adbc.OptionKeyPassword
)

var (
	infoVendorVersion      string
	infoDriverArrowVersion string
)

func init() {
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range info.Deps {
			switch {
			case dep.Path == "github.com/clickzetta/goclickzetta":
				infoVendorVersion = dep.Version
			case strings.HasPrefix(dep.Path, "github.com/apache/arrow-go/"):
				infoDriverArrowVersion = dep.Version
			}
		}
	}
}

type driverImpl struct {
	driverbase.DriverImplBase
}

// NewDriver creates a new ClickZetta driver using the given Arrow allocator.
func NewDriver(alloc memory.Allocator) adbc.Driver {
	info := driverbase.DefaultDriverInfo("ClickZetta")
	// Development builds report "unknown", a value the ADBC validation suite
	// accepts. Release builds set -ldflags -X .../driverbase.infoDriverVersion,
	// which NewDriverImplBase registers over this default.
	if err := info.RegisterInfoCode(adbc.InfoDriverVersion, "unknown"); err != nil {
		panic(err)
	}
	if infoDriverArrowVersion != "" {
		if err := info.RegisterInfoCode(adbc.InfoDriverArrowVersion, infoDriverArrowVersion); err != nil {
			panic(err)
		}
	}
	if infoVendorVersion != "" {
		if err := info.RegisterInfoCode(adbc.InfoVendorVersion, infoVendorVersion); err != nil {
			panic(err)
		}
	}
	return driverbase.NewDriver(&driverImpl{
		DriverImplBase: driverbase.NewDriverImplBase(info, alloc),
	})
}

func (d *driverImpl) NewDatabase(opts map[string]string) (adbc.Database, error) {
	return d.NewDatabaseWithContext(context.Background(), opts)
}

func (d *driverImpl) NewDatabaseWithContext(ctx context.Context, opts map[string]string) (adbc.Database, error) {
	dbBase, err := driverbase.NewDatabaseImplBase(ctx, &d.DriverImplBase)
	if err != nil {
		return nil, err
	}

	db := &databaseImpl{
		DatabaseImplBase: dbBase,
		cfg:              &goclickzetta.Config{},
	}

	if err := db.SetOptions(opts); err != nil {
		return nil, err
	}

	return driverbase.NewDatabase(db), nil
}
