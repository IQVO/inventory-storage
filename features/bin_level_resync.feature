# The bin level resync (ADR 0056). BinStockLevelChanged is raised only when a
# ledger change moves a (bin, sku, owner) level, so a consumer that started
# after a pair last moved never learns it. The resync re-emits the CURRENT
# level of every pair that holds stock or has already published a level (at
# 0 when it went empty) as the ordinary event with reason RESYNC, through
# the same emitter and version counter as a live change; a pair that never
# published and holds no stock emits nothing.
#
# Derived from: ADR 0040 (the level event and its version), ADR 0056 (the
# resync), use-cases.md ResyncBinLevels.

Feature: Re-emitting the current bin levels
  As a consumer that keeps a per-bin level read model from warehouse.inventory.events
  I want the producer to re-emit the current level of every (bin, sku, owner) that holds stock or has published a level
  So that a bin I never saw change is not unknown to me

  Background:
    Given an empty warehouse
    And Bin "RS-A1" with capacity 20 belongs to site "SITE-R"
    And Bin "RS-A2" with capacity 20 belongs to site "SITE-R"
    And Bin "RS-B1" with capacity 20 belongs to site "SITE-S"

  @bdd
  Scenario: A resync emits one RESYNC level per stocked bin and SKU, in bin order
    Given 4 units of SKU "SKU-R1" are Stowed into Bin "RS-A2"
    And 6 units of SKU "SKU-R1" are Stowed into Bin "RS-A1"
    And a Reservation of 2 units of SKU "SKU-R1" for demand "ORDER-R"
    When the bin levels are resynced
    Then the BinStockLevelChanged events published are:
      | bin   | onHand | reserved | reason |
      | RS-A1 | 6      | 0        | RESYNC |
      | RS-A2 | 4      | 2        | RESYNC |
    And the resync emitted 2 levels

  @bdd
  Scenario: A second resync advances each level's version
    Given 3 units of SKU "SKU-R2" are Stowed into Bin "RS-A1"
    When the bin levels are resynced
    And the bin levels are resynced
    Then the BinStockLevelChanged versions published are "1,2"

  @bdd
  Scenario: A bin with no stock left emits its zero level once it has published one
    Given 5 units of SKU "SKU-R3" are Stowed into Bin "RS-A1"
    And the bin levels are resynced
    And I run a Cycle count on Bin "RS-A1" with counted quantity 0
    When the bin levels are resynced
    Then the BinStockLevelChanged events published are:
      | bin   | onHand | reserved | reason |
      | RS-A1 | 5      | 0        | RESYNC |
      | RS-A1 | 0      | 0        | RESYNC |
    And the BinStockLevelChanged versions published are "1,2"
    And the resync emitted 1 level

  @bdd
  Scenario: A bin that never published a level and holds no stock emits nothing
    Given 5 units of SKU "SKU-R3" are Stowed into Bin "RS-A1"
    And I run a Cycle count on Bin "RS-A1" with counted quantity 0
    When the bin levels are resynced
    Then the resync emitted 0 levels
    And the domain event "BinStockLevelChanged" was not published

  @bdd
  Scenario: A resync scoped to one site leaves the other sites alone
    Given 2 units of SKU "SKU-R4" are Stowed into Bin "RS-A1"
    And 7 units of SKU "SKU-R4" are Stowed into Bin "RS-B1"
    When the bin levels of site "SITE-S" are resynced
    Then the BinStockLevelChanged events published are:
      | bin   | onHand | reserved | reason |
      | RS-B1 | 7      | 0        | RESYNC |
    And the resync emitted 1 level
