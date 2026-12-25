# ShopStream make targets.
#
# Usage:
#   make up-phase1   # start phase 1 services (detached)
#   make up-phaseN   # start phase N services (detached)
#   make logs <svc>  # stream logs for a service
#   make down        # stop and remove all containers + volumes
#   make reset       # alias for make down (clean slate)

COMPOSE ?= docker compose

.PHONY: up-phase1 up-phase2 up-phase3 up-phase4 up-phase5 up-phase6 up-phase7 up-phase8 down logs reset

up-phase1:
	$(COMPOSE) --profile phase1 up -d

up-phase2:
	$(COMPOSE) --profile phase2 up -d

up-phase3:
	$(COMPOSE) --profile phase3 up -d

up-phase4:
	$(COMPOSE) --profile phase4 up -d

up-phase5:
	$(COMPOSE) --profile phase5 up -d

up-phase6:
	$(COMPOSE) --profile phase6 up -d

up-phase7:
	$(COMPOSE) --profile phase7 up -d

up-phase8:
	$(COMPOSE) --profile phase8 up -d

down:
	$(COMPOSE) down -v --remove-orphans

reset: down

logs:
	$(COMPOSE) logs -f $(filter-out $@,$(MAKECMDGOALS))

%:
	@:
