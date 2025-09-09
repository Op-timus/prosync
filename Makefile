CC ?= gcc
CFLAGS ?= -O2 -Wall -Wextra -pedantic -D_GNU_SOURCE -std=gnu99
BIN ?= prosync

all: $(BIN)
$(BIN): prosync.c
	$(CC) $(CFLAGS) -o $(BIN) prosync.c

install: $(BIN)
	install -Dm0755 $(BIN) /usr/local/bin/$(BIN)

clean:
	rm -f $(BIN)
.PHONY: all clean install

