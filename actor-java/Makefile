.PHONY: all build run run-bg run-verbose run-basic run-off stop clean test help

JAVA_PKG = com/actor/demo
JAVA_SRC = src/main/java/$(JAVA_PKG)
JAVA_OUT = out

TRACE_LEVEL ?= VERBOSE
LOG_FILE ?= actor-trace.log
TRACE_OPTS = -Dactor.trace=$(TRACE_LEVEL) -Dactor.logfile=$(LOG_FILE)

all: build

build:
	@mkdir -p $(JAVA_OUT)
	@echo "Compiling Java files..."
	@javac -d $(JAVA_OUT) $(JAVA_SRC)/*.java
	@echo "Compilation complete."

run: build
	@echo "Running actor demo with TRACE=$(TRACE_LEVEL)..."
	@java $(TRACE_OPTS) -cp $(JAVA_OUT) com.actor.demo.Main

run-bg: build
	@echo "Running actor demo in background with TRACE=$(TRACE_LEVEL)..."
	@java $(TRACE_OPTS) -cp $(JAVA_OUT) com.actor.demo.Main &
	@echo "Demo started."

run-verbose: TRACE_LEVEL = VERBOSE
run-verbose: run

run-basic: TRACE_LEVEL = BASIC
run-basic: run

run-basic-verbose:
	@echo "Running with BASIC level (no timing/channel traces)..."
	@java -Dactor.trace=BASIC -Dactor.logfile=actor-basic.log -cp $(JAVA_OUT) com.actor.demo.Main

run-off: TRACE_LEVEL = OFF
run-off: run

stop:
	@echo "Stopping Java demo..."
	@pkill -f "java.*actor" 2>/dev/null || true
	@echo "Stopped."

clean:
	@echo "Cleaning build artifacts..."
	@rm -rf $(JAVA_OUT)
	@rm -f *.log
	@echo "Clean complete."

test: build
	@echo "Running tests..."
	@echo "(No tests defined yet)"

help:
	@echo "Available targets:"
	@echo "  make build              - Compile Java files"
	@echo "  make run                - Compile and run demo (TRACE=$(TRACE_LEVEL))"
	@echo "  make run-bg             - Run demo in background"
	@echo "  make run-verbose        - Run with VERBOSE tracing (default)"
	@echo "  make run-basic         - Run with BASIC tracing"
	@echo "  make run-off            - Run with tracing OFF"
	@echo "  make run-basic-verbose  - Run with BASIC level to file"
	@echo "  make stop               - Stop running demo"
	@echo "  make clean              - Remove build artifacts and logs"
	@echo "  make test                - Run tests"
	@echo "  make help               - Show this help message"
	@echo ""
	@echo "Environment variables:"
	@echo "  TRACE_LEVEL   - VERBOSE, BASIC, or OFF (default: VERBOSE)"
	@echo "  LOG_FILE      - Log output filename (default: actor-trace.log)"
	@echo ""
	@echo "Examples:"
	@echo "  make run                # VERBOSE tracing to console and file"
	@echo "  TRACE_LEVEL=BASIC make run  # BASIC tracing"
	@echo "  LOG_FILE=debug.log make run  # Custom log file"
