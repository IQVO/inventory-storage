Feature: Booking a floor count (ADR 0066)
  A COUNT task's TaskCompleted is booked as the bin's cycle count, unless the
  bin's level moved after the task was raised.

  Background:
    Given an empty warehouse
    And a Bin "WH1-STOR-AMB-A01-01-01-A" with capacity 100
    And 10 units of SKU "SKU-1" have been Received
    And 10 units of SKU "SKU-1" are Stowed into Bin "WH1-STOR-AMB-A01-01-01-A"
    And Bin "WH1-STOR-AMB-A01-01-01-A" is at site "WH1"
    And the count programme may run automatic triggers
    When I ask for a count of Bin "WH1-STOR-AMB-A01-01-01-A"

  Scenario: A matching floor count closes the task
    When the floor counts 10 in Bin "WH1-STOR-AMB-A01-01-01-A"
    Then the count task of Bin "WH1-STOR-AMB-A01-01-01-A" completed with outcome "MATCH"
    And Bin "WH1-STOR-AMB-A01-01-01-A" holds 10 located and 0 unlocated eaches

  Scenario: A short floor count unlocates the missing eaches
    When the floor counts 9 in Bin "WH1-STOR-AMB-A01-01-01-A"
    Then the count task of Bin "WH1-STOR-AMB-A01-01-01-A" completed with outcome "SHORT"
    And Bin "WH1-STOR-AMB-A01-01-01-A" holds 9 located and 1 unlocated eaches

  Scenario: An over floor count books no stock
    When the floor counts 12 in Bin "WH1-STOR-AMB-A01-01-01-A"
    Then the count task of Bin "WH1-STOR-AMB-A01-01-01-A" completed with outcome "OVER"
    And Bin "WH1-STOR-AMB-A01-01-01-A" holds 10 located and 0 unlocated eaches

  Scenario: A bin that moved is not booked and is counted again
    Given a Reservation of 4 units of SKU "SKU-1" for demand "ORD-1"
    When I Confirm the pick for the Reservation
    And the floor counts 10 in Bin "WH1-STOR-AMB-A01-01-01-A"
    Then the count task of Bin "WH1-STOR-AMB-A01-01-01-A" completed with outcome "RECOUNT_NEEDED"
    And Bin "WH1-STOR-AMB-A01-01-01-A" has 1 OPEN count task for "MANUAL"
    And Bin "WH1-STOR-AMB-A01-01-01-A" holds 6 located and 0 unlocated eaches
    And 2 "CountTaskRaised" events were published

  Scenario: A redelivered completion is booked once
    When the floor counts 9 in Bin "WH1-STOR-AMB-A01-01-01-A"
    And the floor count is delivered again
    Then Bin "WH1-STOR-AMB-A01-01-01-A" holds 9 located and 1 unlocated eaches
    And 1 "CountTaskCompleted" event was published
