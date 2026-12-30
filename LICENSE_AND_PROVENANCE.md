# License & Provenance Statement (`b6_mq_feat_22601` — BrokerStream)

## 1. Originality & Data Provenance
- **100% Original Work**: All Python source code (`environment/app/`, `solution/files/`), shell entrypoints (`solution/solve.sh`, `tests/test.sh`, `ci/verify_docker.sh`), tests (`tests/test_outputs.py`), executable rubric (`rubric/`), trial records (`trial/`), audit harnesses (`audit/`), and documentation (`instruction.md`, `README.md`, `task.toml`) were authored from scratch specifically for ClawHunt Order `#22601`.
- **No Stripped OSS**: Not derived by removing code from Kafka, Pulsar, RabbitMQ, or any existing open-source repository.
- **Synthetic Fixtures Only**: `environment/app/seed_data.py` contains exclusively fictional topics, synthetic messages, mock retry queues, fake producer IDs, and simulated DLQ entries. It contains **zero** real customer streams, production credentials, personal data (PII), or API keys.
- **Third-Party Dependencies**: Runtime uses **Python standard library only**. Optional `pytest==8.3.4` (MIT License) is listed in `environment/requirements.txt` solely for Harbor test-runner compatibility.

## 2. License Grant (MIT + Irrevocable AI Training & Modification Rights)

Copyright (c) 2026 BrokerStream Task Authors (delivered via ApexForge-Auto)

Permission is hereby granted, free of charge, to any person obtaining a copy of this software, benchmark specification, tests, fixtures, rubric, trial records, audit artifacts, and associated documentation files (the "Software"), to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all copies or substantial portions of the Software.

In addition, the authors grant an **irrevocable, perpetual, worldwide, royalty-free, non-exclusive license** to use, copy, adapt, rewrite, redistribute, and incorporate the Software for **AI model training, fine-tuning, reinforcement learning, evaluation, and benchmarking**.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
