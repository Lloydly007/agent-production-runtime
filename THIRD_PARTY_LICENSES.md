# Third-party licenses

APR does not vendor third-party source code. The table below lists direct runtime/build/test
dependencies and research references actually used during the 2026-12-23 implementation.

| Component | Version / usage | License (recorded 2026-12-23) | Usage in APR |
|---|---|---|---|
| psutil | 7.2.2, direct runtime dependency | BSD-3-Clause | Process-tree inspection/termination, memory/CPU sampling |
| Python | 3.13.9 host runtime | PSF License | Language runtime, stdlib sqlite3/subprocess/threading |
| SQLite | 3.50.4 (embedded in Python sqlite3) | Public Domain | Embedded durable state database |
| setuptools | 84.2.1, build backend | MIT | Editable packaging only; not a runtime dependency |
| DeepSeek Harness CLI | Local installation probed only; not bundled | MIT (per upstream research) | Optional external execution backend integration probe; no code copied |
| NETEM Vocabulary Benchmark | Read-only architecture study; not bundled | MIT for original source; datasets separately restricted | Conceptual provenance only; no source/data copied |

Research references (no code copied): Temporal (MIT), Prefect (Apache-2.0), Dagster (Apache-2.0),
Apache Airflow (Apache-2.0), Celery (BSD-3-Clause), Ray (Apache-2.0), LangGraph (MIT),
Microsoft AutoGen (code MIT, docs CC-BY-4.0; repository archived), OpenAI Agents SDK (MIT),
OpenAI Codex (Apache-2.0), DeepSeek Harness (MIT). Exact official links and verification notes are
in research/mature-frameworks.md sections 1 and 4.

## psutil BSD 3-Clause License

~~~text
BSD 3-Clause License

Copyright (c) 2009, Jay Loden, Dave Daeschler, Giampaolo Rodola
All rights reserved.

Redistribution and use in source and binary forms, with or without modification,
are permitted provided that the following conditions are met:

 * Redistributions of source code must retain the above copyright notice, this
   list of conditions and the following disclaimer.

 * Redistributions in binary form must reproduce the above copyright notice,
   this list of conditions and the following disclaimer in the documentation
   and/or other materials provided with the distribution.

 * Neither the name of the psutil authors nor the names of its contributors
   may be used to endorse or promote products derived from this software without
   specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE LIABLE FOR
ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
(INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON
ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
(INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
~~~
