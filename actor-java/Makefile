.PHONY: all build run run-bg stop clean test help

JAVA_PKG = com/actor/demo
JAVA_SRC = src/main/java/$(JAVA_PKG)
JAVA_OUT = out

all: build

build:
	@mkdir -p $(JAVA_OUT)
	@echo "Compiling Java files..."
	@javac -d $(JAVA_OUT) $(JAVA_SRC)/*.java
	@echo "Compilation complete."

run: build
	@echo "Running actor demo..."
	@java -cp $(JAVA_OUT) com.actor.demo.Main

run-bg: build
	@echo "Running actor demo in background..."
	@java -cp $(JAVA_OUT) com.actor.demo.Main &
	@echo "Demo started."

stop:
	@echo "Stopping Java demo..."
	@pkill -f "java.*actor" 2>/dev/null || true
	@echo "Stopped."

clean:
	@echo "Cleaning build artifacts..."
	@rm -rf $(JAVA_OUT)
	@echo "Clean complete."

test: build
	@echo "Running tests..."
	@echo "(No tests defined yet)"

help:
	@echo "Available targets:"
	@echo "  make build   - Compile Java files"
	@echo "  make run     - Compile and run demo"
	@echo "  make run-bg  - Run demo in background"
	@echo "  make stop    - Stop running demo"
	@echo "  make clean   - Remove build artifacts"
	@echo "  make test    - Run tests"
	@echo "  make help    - Show this help message"
