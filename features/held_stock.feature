# Derived from:
#   - docs/docs/adr/0052-held-stock-and-disposition.md — a Damaged line of
#     inbound-receiving's ReceiptLineReceived is booked as HELD stock instead
#     of being dropped; a held unit has no usable quantity and can never be
#     reserved; a disposition (RELEASE, RETURN_TO_VENDOR, SCRAP, REWORK)
#     settles it.
#   - The event arrives from Kafka, so it is seeded through
#     BookInboundReceiptLine, the use case the consumer calls; assertions go
#     through REST and the published domain events.

Feature: Held stock and disposition
  Damaged receipt lines are held out of usable stock, visible and decided
  upon, instead of vanishing from the inventory view.

  Background:
    Given an empty warehouse

  @bdd
  Scenario: A damaged receipt line is held, not usable, then returned to vendor
    When inbound-receiving reports line "RL-1" of 4 units of SKU "SKU-H" in Damaged condition
    Then the domain event "StockHeld" was published exactly 1 time
    And the Usable inventory for SKU "SKU-H" is 0
    And the held stock of SKU "SKU-H" is 1 unit of 4 eaches for reason "DAMAGED"
    When I Reserve 1 unit of SKU "SKU-H" for demand "order-held" on line 1
    Then the response status is 409
    When I decide RETURN_TO_VENDOR for the held unit of SKU "SKU-H"
    Then the response status is 200
    And the domain event "StockDispositioned" was published exactly 1 time
    And the held stock of SKU "SKU-H" is 0 units of 0 eaches for reason "DAMAGED"
    And the Usable inventory for SKU "SKU-H" is 0

  @bdd
  Scenario: A redelivered damaged line is held once
    When inbound-receiving reports line "RL-1" of 4 units of SKU "SKU-H" in Damaged condition
    And inbound-receiving reports line "RL-1" of 4 units of SKU "SKU-H" in Damaged condition
    Then the domain event "StockHeld" was published exactly 1 time
    And the held stock of SKU "SKU-H" is 1 unit of 4 eaches for reason "DAMAGED"

  @bdd
  Scenario: A released unit re-enters normal stock, staged until it is stowed
    When inbound-receiving reports line "RL-1" of 4 units of SKU "SKU-H" in Damaged condition
    And I decide RELEASE for the held unit of SKU "SKU-H"
    Then the response status is 200
    And the domain event "StockReleased" was published exactly 1 time
    And the domain event "StockReceived" was published exactly 1 time
    And the held stock of SKU "SKU-H" is 0 units of 0 eaches for reason "DAMAGED"
    And the Usable inventory for SKU "SKU-H" is 0

  @bdd
  Scenario: A rework keeps the unit held under a new reason and a settled unit takes no second decision
    When inbound-receiving reports line "RL-1" of 4 units of SKU "SKU-H" in Damaged condition
    And I decide REWORK for the held unit of SKU "SKU-H"
    Then the response status is 200
    And the held stock of SKU "SKU-H" is 1 unit of 4 eaches for reason "OTHER"
    When I decide SCRAP for the held unit of SKU "SKU-H"
    Then the response status is 200
    When I decide RELEASE for the settled held unit of SKU "SKU-H"
    Then the response status is 409

  # docs/docs/adr/0058-receiving-holds-become-held-stock.md: inbound-receiving's
  # ReceiptLineHeld moves Good units already handed over into HELD stock with
  # the hold's reason (QC_PENDING or SUSPECT); each hold is its own fact.
  @bdd
  Scenario: Good units held by receiving are held stock and not reservable
    When inbound-receiving reports line "RL-1" of 10 units of SKU "SKU-Q" in Good condition
    And inbound-receiving holds 4 Good units of SKU "SKU-Q" on line 1 for reason "QC_PENDING" as hold "H-1"
    Then the domain event "StockHeld" was published exactly 1 time
    And the held stock of SKU "SKU-Q" is 1 unit of 4 eaches for reason "QC_PENDING"
    And the Usable inventory for SKU "SKU-Q" is 0
    When I Reserve 1 unit of SKU "SKU-Q" for demand "order-qc" on line 1
    Then the response status is 409

  @bdd
  Scenario: A redelivered receiving hold is held once, a second hold is its own fact
    When inbound-receiving reports line "RL-1" of 10 units of SKU "SKU-S" in Good condition
    And inbound-receiving holds 3 Good units of SKU "SKU-S" on line 1 for reason "SUSPECT" as hold "H-1"
    And inbound-receiving holds 3 Good units of SKU "SKU-S" on line 1 for reason "SUSPECT" as hold "H-1"
    Then the domain event "StockHeld" was published exactly 1 time
    And the held stock of SKU "SKU-S" is 1 unit of 3 eaches for reason "SUSPECT"
    When inbound-receiving holds 2 Good units of SKU "SKU-S" on line 1 for reason "SUSPECT" as hold "H-2"
    Then the held stock of SKU "SKU-S" is 2 units of 5 eaches for reason "SUSPECT"


  # A hold moves only the units still staged (received, not yet stowed); the
  # part already stowed stays usable and is reported, never held twice.
  @bdd
  Scenario: A hold of a fully staged line moves every unit into held stock
    When inbound-receiving reports line "RL-1" of 6 units of SKU "SKU-F" in Good condition
    And inbound-receiving holds 6 Good units of SKU "SKU-F" on line 1 for reason "QC_PENDING" as hold "H-1"
    Then the held stock of SKU "SKU-F" is 1 unit of 6 eaches for reason "QC_PENDING"
    And the staged stock of SKU "SKU-F" is 0
    And the domain event "StagedHoldShortfall" was published exactly 0 times

  @bdd
  Scenario: A hold after part of the line was stowed holds the rest and reports the shortfall
    Given a Bin "ST-1" with capacity 10
    When inbound-receiving reports line "RL-1" of 5 units of SKU "SKU-P" in Good condition
    And I Stow 3 units of SKU "SKU-P" into Bin "ST-1"
    And inbound-receiving holds 5 Good units of SKU "SKU-P" on line 1 for reason "SUSPECT" as hold "H-1"
    Then the held stock of SKU "SKU-P" is 1 unit of 2 eaches for reason "SUSPECT"
    And the staged stock of SKU "SKU-P" is 0
    And a staged hold shortfall of 3 of 5 units of SKU "SKU-P" was reported
    And the Usable inventory for SKU "SKU-P" is 3
