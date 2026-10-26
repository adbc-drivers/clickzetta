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
	"sync/atomic"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

type refCountedRecordReader struct {
	reader   array.RecordReader
	refCount atomic.Int64
}

func newRefCountedRecordReader(reader array.RecordReader) array.RecordReader {
	wrapped := &refCountedRecordReader{reader: reader}
	wrapped.refCount.Store(1)
	return wrapped
}

func (r *refCountedRecordReader) Retain() {
	r.refCount.Add(1)
}

func (r *refCountedRecordReader) Release() {
	if r.refCount.Add(-1) == 0 {
		r.reader.Release()
		r.reader = nil
	}
}

func (r *refCountedRecordReader) Schema() *arrow.Schema {
	return r.reader.Schema()
}

func (r *refCountedRecordReader) Next() bool {
	return r.reader.Next()
}

func (r *refCountedRecordReader) RecordBatch() arrow.RecordBatch {
	return r.reader.RecordBatch()
}

func (r *refCountedRecordReader) Record() arrow.RecordBatch {
	return r.reader.RecordBatch()
}

func (r *refCountedRecordReader) Err() error {
	return r.reader.Err()
}
