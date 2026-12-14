# Derived from:
#   - docs/docs/adr/0057-cycle-count-overage-reconciliation.md — a cycle count
#     that finds more than the records say records the surplus as an OPEN
#     count overage instead of leaving a DiscrepancyDetected nobody acts on.
#     The surplus is a claim, never stock: a human APPROVES it (a loose stock
#     unit is booked in the counted bin under the rules of a stow) or REJECTS
#     it (nothing is booked). A bare bin-wide count names no SKU, so the
#     approval supplies it; a per-SKU `lines` breakdown on the count names it.
#   - apis/openapi.yaml — GET /count-overages, POST /count-overages/{id}/decisions.
#   - Bin ids are facility-layout location codes: the site of the booked unit
#     is the site of the bin.

Feature: Cycle-count overage reconciliation
  A surplus found by a cycle count is recorded, listed and settled, instead of
  being reported and forgotten.

  Background:
    Given an empty warehouse
    And a Bin "WH1-STOR-AMB-A01-01-01-A" with capacity 20
    And 8 units of SKU "SKU-C" are Stowed into Bin "WH1-STOR-AMB-A01-01-01-A"

  @bdd
  Scenario: A surplus is recorded, not usable, then approved with a SKU and booked
    When I run a Cycle count on Bin "WH1-STOR-AMB-A01-01-01-A" with counted quantity 11
    Then the response status is 200
    And the Cycle count recorded 1 count overage
    And there is 1 OPEN count overage in Bin "WH1-STOR-AMB-A01-01-01-A"
    And the Usable inventory for SKU "SKU-NEW" is 0
    And the Usable inventory for SKU "SKU-C" is 8
    When I approve the OPEN count overage in Bin "WH1-STOR-AMB-A01-01-01-A" supplying SKU "SKU-NEW"
    Then the response status is 200
    And the count overage response is APPROVED for 3 eaches of SKU "SKU-NEW"
    And the domain event "CountOverageReconciled" was published exactly 1 time
    And the Usable inventory for SKU "SKU-NEW" is 3
    And the Usable inventory for SKU "SKU-C" is 8
    And there is 0 OPEN count overages in Bin "WH1-STOR-AMB-A01-01-01-A"
    And there is 1 APPROVED count overage in Bin "WH1-STOR-AMB-A01-01-01-A"

  @bdd
  Scenario: An approval without a SKU is refused when the count named none
    When I run a Cycle count on Bin "WH1-STOR-AMB-A01-01-01-A" with counted quantity 11
    And I approve the OPEN count overage in Bin "WH1-STOR-AMB-A01-01-01-A"
    Then the response status is 422
    And the problem detail type is "overage-sku-required"
    And there is 1 OPEN count overage in Bin "WH1-STOR-AMB-A01-01-01-A"
    And the domain event "CountOverageReconciled" was not published

  @bdd
  Scenario: A per-SKU breakdown names the stock, so the approval needs no SKU
    When I run a Cycle count on Bin "WH1-STOR-AMB-A01-01-01-A" with counted quantity 12 and lines "SKU-C:8, SKU-FOUND:4"
    Then the response status is 200
    And the Cycle count recorded 1 count overage
    And the OPEN count overage in Bin "WH1-STOR-AMB-A01-01-01-A" is 4 eaches of SKU "SKU-FOUND"
    When I approve the OPEN count overage in Bin "WH1-STOR-AMB-A01-01-01-A"
    Then the response status is 200
    And the Usable inventory for SKU "SKU-FOUND" is 4

  @bdd
  Scenario: A rejected surplus books nothing
    When I run a Cycle count on Bin "WH1-STOR-AMB-A01-01-01-A" with counted quantity 11
    And I reject the OPEN count overage in Bin "WH1-STOR-AMB-A01-01-01-A"
    Then the response status is 200
    And the count overage response is REJECTED for 3 eaches of SKU ""
    And the domain event "CountOverageRejected" was published exactly 1 time
    And the domain event "CountOverageReconciled" was not published
    And the Usable inventory for SKU "SKU-C" is 8
    And there is 1 REJECTED count overage in Bin "WH1-STOR-AMB-A01-01-01-A"

  @bdd
  Scenario: A decided overage cannot be decided again
    When I run a Cycle count on Bin "WH1-STOR-AMB-A01-01-01-A" with counted quantity 11
    And I approve the OPEN count overage in Bin "WH1-STOR-AMB-A01-01-01-A" supplying SKU "SKU-NEW"
    And I reject the APPROVED count overage in Bin "WH1-STOR-AMB-A01-01-01-A"
    Then the response status is 409
    And the problem detail type is "count-overage-closed"
    And the domain event "CountOverageReconciled" was published exactly 1 time
    And the Usable inventory for SKU "SKU-NEW" is 3

  @bdd
  Scenario: An approval the bin has no room for is refused and the overage stays open
    When I run a Cycle count on Bin "WH1-STOR-AMB-A01-01-01-A" with counted quantity 11
    And I register Bin "WH1-STOR-AMB-A01-01-01-A" with capacity 9
    And I approve the OPEN count overage in Bin "WH1-STOR-AMB-A01-01-01-A" supplying SKU "SKU-NEW"
    Then the response status is 409
    And the problem detail type is "bin-full"
    And there is 1 OPEN count overage in Bin "WH1-STOR-AMB-A01-01-01-A"
    And the Usable inventory for SKU "SKU-NEW" is 0

  @bdd
  Scenario: A breakdown that does not add up to the count is refused
    When I run a Cycle count on Bin "WH1-STOR-AMB-A01-01-01-A" with counted quantity 12 and lines "SKU-C:8, SKU-FOUND:3"
    Then the response status is 422
    And the problem detail type is "count-lines-mismatch"
    And there is 0 OPEN count overages in Bin "WH1-STOR-AMB-A01-01-01-A"
    And the domain event "DiscrepancyDetected" was not published

  @bdd
  Scenario: A shortfall or a matching count records no overage
    When I run a Cycle count on Bin "WH1-STOR-AMB-A01-01-01-A" with counted quantity 5
    Then there is 0 OPEN count overages in Bin "WH1-STOR-AMB-A01-01-01-A"
