CFLAGS ?= -O2 -g
override CPPFLAGS += -Iinclude
override CFLAGS += -Wall -Wextra -pthread -MMD -MP
override LDFLAGS += -pthread

# make clean && make test SANITIZE=address,undefined
ifdef SANITIZE
override CFLAGS += -fsanitize=$(SANITIZE) -fno-omit-frame-pointer -fno-sanitize-recover=all
override LDFLAGS += -fsanitize=$(SANITIZE)
endif

BINARIES = scheduler worker client
objects = $(patsubst src/%.c,build/%.o,$(wildcard src/$(1)/*.c))
COMMON = $(call objects,common)

.PHONY: all test clean

all: $(BINARIES)

.SECONDEXPANSION:
$(BINARIES): $$(call objects,$$@) $(COMMON)
	$(CC) $(LDFLAGS) $^ -o $@

build/%.o: src/%.c
	@mkdir -p $(@D)
	$(CC) $(CPPFLAGS) $(CFLAGS) -c $< -o $@

tests/jobs/testjob: tests/jobs/testjob.c
	$(CC) -O0 -g -Wall -Wextra $< -o $@

test: all tests/jobs/testjob
	python3 -m unittest discover -s tests -v

clean:
	rm -rf build $(BINARIES) tests/jobs/testjob

-include $(wildcard build/*/*.d)
