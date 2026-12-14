Feature: A location out of service takes no new stock (ADR 0060)
  facility-layout takes a location out of service for a while (a damaged beam,
  a spill) and returns it later. While it is out, no REST write puts stock into
  it; the stock already there stays where it is and can be moved out.

  Background:
    Given bin "WH1-RCV-DEC-D01-01-01-A" of site "WH1" with capacity 100
    And bin "WH1-STOR-RSV-A01-01-01-A" of site "WH1" with capacity 100 of location type "PalletRack"
    And tote "TOTE-1" is registered

  Scenario: A loose stow into an out-of-service location is refused until it returns
    Given facility-layout takes bin "WH1-STOR-RSV-A01-01-01-A" out of service
    When 5 of "SKU-1" are stowed loose into "WH1-STOR-RSV-A01-01-01-A"
    Then the stow is refused with "location-out-of-service"
    And bin "WH1-STOR-RSV-A01-01-01-A" holds 0 eaches and bin "WH1-RCV-DEC-D01-01-01-A" holds 0
    When facility-layout returns bin "WH1-STOR-RSV-A01-01-01-A" to service
    And 5 of "SKU-1" are stowed loose into "WH1-STOR-RSV-A01-01-01-A"
    Then bin "WH1-STOR-RSV-A01-01-01-A" holds 5 eaches and bin "WH1-RCV-DEC-D01-01-01-A" holds 0

  Scenario: A tote is not stowed into an out-of-service location
    Given tote "TOTE-1" in "WH1-RCV-DEC-D01-01-01-A" holds 4 of "SKU-1"
    And facility-layout takes bin "WH1-STOR-RSV-A01-01-01-A" out of service
    When tote "TOTE-1" is stowed into "WH1-STOR-RSV-A01-01-01-A"
    Then the stow is refused with "location-out-of-service"
    And tote "TOTE-1" is in "WH1-RCV-DEC-D01-01-01-A" holding 4 of "SKU-1"

  Scenario: Stock already in an out-of-service location can be moved out, not in
    Given 5 of "SKU-1" are stowed loose into "WH1-STOR-RSV-A01-01-01-A"
    And facility-layout takes bin "WH1-STOR-RSV-A01-01-01-A" out of service
    When 2 of "SKU-1" are relocated from "WH1-STOR-RSV-A01-01-01-A" to "WH1-RCV-DEC-D01-01-01-A"
    Then bin "WH1-STOR-RSV-A01-01-01-A" holds 3 eaches and bin "WH1-RCV-DEC-D01-01-01-A" holds 2
    When 1 of "SKU-1" are relocated from "WH1-RCV-DEC-D01-01-01-A" to "WH1-STOR-RSV-A01-01-01-A"
    Then the stow is refused with "location-out-of-service"
    And bin "WH1-STOR-RSV-A01-01-01-A" holds 3 eaches and bin "WH1-RCV-DEC-D01-01-01-A" holds 2

  Scenario: An empty tote is not stowed into an out-of-service location
    Given tote "TOTE-1" is stowed into "WH1-RCV-DEC-D01-01-01-A"
    And facility-layout takes bin "WH1-STOR-RSV-A01-01-01-A" out of service
    When tote "TOTE-1" is stowed into "WH1-STOR-RSV-A01-01-01-A"
    Then the stow is refused with "location-out-of-service"
    And tote "TOTE-1" is in "WH1-RCV-DEC-D01-01-01-A" holding nothing
