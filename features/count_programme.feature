Feature: Count programme (ADR 0063)
  Count tasks say which bin to count. They never change the ledger: the cycle
  count of the bin does, and it completes the task. Automatic triggers are off
  until a site policy turns them on, and need the exact shortfall mode.

  Background:
    Given an empty warehouse
    And a Bin "WH1-STOR-AMB-A01-01-01-A" with capacity 100
    And 10 units of SKU "SKU-1" have been Received
    And 10 units of SKU "SKU-1" are Stowed into Bin "WH1-STOR-AMB-A01-01-01-A"
    And Bin "WH1-STOR-AMB-A01-01-01-A" is at site "WH1"

  Scenario: A manual task is raised once and closed by the cycle count
    When I ask for a count of Bin "WH1-STOR-AMB-A01-01-01-A"
    Then the response status is 201
    When I ask for a count of Bin "WH1-STOR-AMB-A01-01-01-A"
    Then the response status is 200
    And Bin "WH1-STOR-AMB-A01-01-01-A" has 1 OPEN count task for "MANUAL"
    And 1 "CountTaskRaised" event was published
    When I run a Cycle count on Bin "WH1-STOR-AMB-A01-01-01-A" with counted quantity 10
    Then Bin "WH1-STOR-AMB-A01-01-01-A" has 0 OPEN count tasks
    And the count task of Bin "WH1-STOR-AMB-A01-01-01-A" completed with outcome "MATCH"
    And 1 "CountTaskCompleted" event was published

  Scenario: A task for an unregistered bin is refused
    When I ask for a count of Bin "WH1-STOR-AMB-A01-01-01-Z"
    Then the response status is 404
    And the problem detail type is "bin-not-found"

  Scenario: Automatic triggers are refused while shortfalls are booked per unit
    When I set the count policy of site "WH1" to:
      """
      {"overageRecount": true}
      """
    Then the response status is 409
    And the problem detail type is "count-shortfall-mode-unit"

  Scenario: An invalid policy is refused
    When I set the count policy of site "WH1" to:
      """
      {"cadenceIntervalHours": -1}
      """
    Then the response status is 422
    And the problem detail type is "invalid-count-policy"

  Scenario: A site without a policy counts and picks as before
    Given the count programme may run automatic triggers
    And a Reservation of 10 units of SKU "SKU-1" for demand "ORD-1"
    When I Confirm the pick for the Reservation
    And I run a Cycle count on Bin "WH1-STOR-AMB-A01-01-01-A" with counted quantity 3
    Then Bin "WH1-STOR-AMB-A01-01-01-A" has 0 OPEN count tasks
    And 0 "CountTaskRaised" events were published
    And 0 "CountTaskCompleted" events were published

  Scenario: A pick that leaves a bin low raises a task
    Given the count programme may run automatic triggers
    When I set the count policy of site "WH1" to:
      """
      {"lowAfterPickThreshold": 2}
      """
    Then the response status is 200
    Given a Reservation of 8 units of SKU "SKU-1" for demand "ORD-1"
    When I Confirm the pick for the Reservation
    Then Bin "WH1-STOR-AMB-A01-01-01-A" has 1 OPEN count task for "LOW_AFTER_PICK"

  Scenario: A pick that leaves enough raises nothing
    Given the count programme may run automatic triggers
    When I set the count policy of site "WH1" to:
      """
      {"lowAfterPickThreshold": 0}
      """
    Given a Reservation of 8 units of SKU "SKU-1" for demand "ORD-1"
    When I Confirm the pick for the Reservation
    Then Bin "WH1-STOR-AMB-A01-01-01-A" has 0 OPEN count tasks

  Scenario: An overage raises one recount, and counting it again raises no other
    Given the count programme may run automatic triggers
    When I set the count policy of site "WH1" to:
      """
      {"overageRecount": true}
      """
    And I run a Cycle count on Bin "WH1-STOR-AMB-A01-01-01-A" with counted quantity 12
    Then Bin "WH1-STOR-AMB-A01-01-01-A" has 1 OPEN count task for "OVERAGE"
    When I run a Cycle count on Bin "WH1-STOR-AMB-A01-01-01-A" with counted quantity 12
    Then Bin "WH1-STOR-AMB-A01-01-01-A" has 0 OPEN count tasks
    And the count task of Bin "WH1-STOR-AMB-A01-01-01-A" completed with outcome "OVER"

  Scenario: A matching observation raises nothing and a differing one raises a task
    Given the count programme may run automatic triggers
    When I set the count policy of site "WH1" to:
      """
      {"observationRecount": true}
      """
    And 10 eaches are observed in Bin "WH1-STOR-AMB-A01-01-01-A"
    Then the observation reports 0 exceptions
    And Bin "WH1-STOR-AMB-A01-01-01-A" has 0 OPEN count tasks
    When 9 eaches are observed in Bin "WH1-STOR-AMB-A01-01-01-A"
    Then the observation reports 1 exception
    And Bin "WH1-STOR-AMB-A01-01-01-A" has 1 OPEN count task for "OBSERVATION"
    And Bin "WH1-STOR-AMB-A01-01-01-A" holds 10 located and 0 unlocated eaches

  Scenario: An observation without the trigger is reported and raises nothing
    When 9 eaches are observed in Bin "WH1-STOR-AMB-A01-01-01-A"
    Then the observation reports 1 exception
    And Bin "WH1-STOR-AMB-A01-01-01-A" has 0 OPEN count tasks

  Scenario: The cadence sweep raises a task for a bin not counted within the interval
    Given the count programme may run automatic triggers
    When I set the count policy of site "WH1" to:
      """
      {"cadenceIntervalHours": 24}
      """
    And I run a Cycle count on Bin "WH1-STOR-AMB-A01-01-01-A" with counted quantity 10
    And the count cadence sweep runs
    Then Bin "WH1-STOR-AMB-A01-01-01-A" has 0 OPEN count tasks
    When time advances by 1500 minutes
    And the count cadence sweep runs
    And the count cadence sweep runs
    Then Bin "WH1-STOR-AMB-A01-01-01-A" has 1 OPEN count task for "CADENCE"

  Scenario: A short pick raises one count task, once per event
    Given the count programme may run automatic triggers
    When I set the count policy of site "WH1" to:
      """
      {"shortPickRecount": true}
      """
    And a short pick of SKU "SKU-1" is reported for Bin "WH1-STOR-AMB-A01-01-01-A"
    Then Bin "WH1-STOR-AMB-A01-01-01-A" has 1 OPEN count task for "SHORT_PICK"
    And Bin "WH1-STOR-AMB-A01-01-01-A" holds 10 located and 0 unlocated eaches
    When the short pick is delivered again
    Then 1 "CountTaskRaised" event was published

  Scenario: A short pick books what was picked, so the recount finds only what is missing
    Given the count programme may run automatic triggers
    When I set the count policy of site "WH1" to:
      """
      {"shortPickRecount": true}
      """
    And a Reservation of 5 units of SKU "SKU-1" for demand "order-1"
    And a short pick with 3 picked of SKU "SKU-1" for order "order-1" is reported for Bin "WH1-STOR-AMB-A01-01-01-A"
    Then Bin "WH1-STOR-AMB-A01-01-01-A" holds 7 located and 0 unlocated eaches
    When the floor counts 5 in Bin "WH1-STOR-AMB-A01-01-01-A"
    Then Bin "WH1-STOR-AMB-A01-01-01-A" holds 5 located and 2 unlocated eaches
    And the count task of Bin "WH1-STOR-AMB-A01-01-01-A" completed with outcome "SHORT"

  Scenario: A short pick raises nothing without the trigger
    Given the count programme may run automatic triggers
    When a short pick of SKU "SKU-1" is reported for Bin "WH1-STOR-AMB-A01-01-01-A"
    Then Bin "WH1-STOR-AMB-A01-01-01-A" has 0 OPEN count tasks
    And 0 "CountTaskRaised" events were published

  Scenario: The short-pick trigger is refused while shortfalls are booked per unit
    When I set the count policy of site "WH1" to:
      """
      {"shortPickRecount": true}
      """
    Then the response status is 409
    And the problem detail type is "count-shortfall-mode-unit"
