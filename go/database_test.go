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

import "testing"

func TestNormalizeServiceURL(t *testing.T) {
	tests := []struct {
		name     string
		service  string
		protocol string
		expected string
	}{
		{name: "default https", service: "api.clickzetta.com", expected: "https://api.clickzetta.com"},
		{name: "explicit http", service: "api.clickzetta.com/", protocol: "http", expected: "http://api.clickzetta.com"},
		{name: "preserve scheme", service: "https://api.clickzetta.com/", protocol: "http", expected: "https://api.clickzetta.com"},
		{name: "empty", expected: ""},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			actual := normalizeServiceURL(test.service, test.protocol)
			if actual != test.expected {
				t.Fatalf("normalizeServiceURL() = %q, want %q", actual, test.expected)
			}
		})
	}
}
