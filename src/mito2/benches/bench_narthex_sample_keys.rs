// Copyright 2023 Greptime Team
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

//! Reads an audited pair of original and keyless Narthex sample fixtures.

fn main() {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.is_empty() {
        eprintln!(
            "usage: bench_narthex_sample_keys DB_ROOT TABLE_DIR CONVERSION_DIR SCRATCH_DIR [REPETITIONS | --memory ARM WORKLOAD]"
        );
        return;
    }
    mito2::test_util::run_narthex_sample_keys(&args).unwrap();
}
