PREFIX ?= $(HOME)/.local
BINDIR ?= $(PREFIX)/bin
SYSTEMD_USER_DIR ?= $(HOME)/.config/systemd/user
CODEX_SKILLS_DIR ?= $(HOME)/.codex/skills/auto-resume

.PHONY: build test vet install install-service install-skill clean

build:
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o codex-autoresume ./cmd/codex-autoresume

vet:
	CGO_ENABLED=0 go vet ./...

test:
	CGO_ENABLED=0 go test -v ./...

install: build
	install -d "$(BINDIR)"
	install -m 0755 codex-autoresume "$(BINDIR)/codex-autoresume"

install-skill:
	install -d "$(CODEX_SKILLS_DIR)"
	install -m 0644 skills/auto-resume/SKILL.md "$(CODEX_SKILLS_DIR)/SKILL.md"

install-service: install
	install -d "$(SYSTEMD_USER_DIR)"
	install -m 0644 contrib/codex-autoresume.service "$(SYSTEMD_USER_DIR)/codex-autoresume.service"
	systemctl --user daemon-reload
	systemctl --user enable --now codex-autoresume.service

clean:
	rm -f codex-autoresume
