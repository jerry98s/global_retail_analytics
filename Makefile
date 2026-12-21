PYTHON ?= python3
DEMO_ROOT ?= .local/demo-v2
DEMO_VENV ?= .local/demo-venv
DEMO_PYTHON ?= $(DEMO_VENV)/bin/python
VERSION ?= 1
DOMAIN ?= all
DEMO = "$(DEMO_PYTHON)" -m demo.pipeline --root "$(DEMO_ROOT)"

.DEFAULT_GOAL := help
.PHONY: help setup generate run report reconcile test

help:
	@echo 'Retail V2 demo: make setup generate run report'
	@echo 'Apply late corrections: make run report VERSION=2'
	@echo 'Run one domain: make run DOMAIN=finance VERSION=1'
	@echo 'Audit finance: make reconcile; regression suite: make test'

setup:
	"$(PYTHON)" -m venv "$(DEMO_VENV)"
	"$(DEMO_PYTHON)" -m pip install -r demo/requirements.txt

generate:
	$(DEMO) generate

run:
	$(DEMO) run --version "$(VERSION)" --domain "$(DOMAIN)"

report:
	$(DEMO) report

reconcile:
	$(DEMO) reconcile

test:
	"$(DEMO_PYTHON)" -m unittest discover -s demo/tests -v
