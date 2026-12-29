.PHONY: up down logs status data train robustness bench clean

up:
	cp -n .env.example .env || true
	docker compose up --build -d
	@echo "Dashboard:        http://localhost:5173"
	@echo "API /metrics:     http://localhost:8000/metrics"
	@echo "Redpanda Console: http://localhost:8080"

down:
	docker compose down

logs:
	docker compose logs -f --tail=100 producer processor api

status:
	docker compose ps

# Download PhysioNet MIT-BIH and prepare strict DS1/DS2 patient-level split
data:
	python3 -m pip install -r research/requirements.txt
	PYTHONPATH=. python3 research/prepare_mitbih.py --out-dir data

# Train baseline + 1D-CNN and export models/ecg_cnn.onnx
train:
	PYTHONPATH=. python3 research/train_baseline.py --data-dir data --models-dir models

# Run Module 6 offline robustness & OOD experiment suite
robustness:
	PYTHONPATH=. python3 research/robustness_eval.py --data-dir data --models-dir models --out-dir research/outputs

# Benchmark live pipeline latency across speed multipliers
bench:
	python3 benchmarks/bench_latency.py --api http://localhost:8000 --out benchmarks/results.md

clean:
	docker compose down -v
	rm -rf research/outputs
