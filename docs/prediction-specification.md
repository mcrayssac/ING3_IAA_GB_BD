# Prediction Specification

This document defines the fare estimate of the prediction service. It fixes the target, the
inputs known at pickup, the historical trips that train, validate, and test the models, the
baselines, and the evaluation protocol that selects and tests one model. It is the output of
roadmap task [M6.1](roadmap.md#m6-fare-prediction--exercise-5). It relies on version 1 of the
[cleaned data contract](cleaned-data-contract.md). M6.2 takes from it the datasets, baselines,
metrics, and ordered decisions with which it trains, compares, and scores the candidates.
M6.3 takes from it the inputs of the frozen model and the requests that receive no estimate.

[![M6.1 prediction specification in four blocks. 1. A request at pickup gives the local pickup date and time, the pickup zone, and the announced destination zone, all required, and an optional passenger count whose unknown state is distinct from zero. In historical trips, DOLocationID stands in for the destination, the target is total_amount as recorded, without cash tips and with zero totals kept, negative or NULL totals and unusable pickup times are excluded from the datasets, and months follow the local pickup date, not source_month. 2. Routing gives an estimate for two identified geographic zones. Inbound trips from 265 and outbound trips to 265 get one only if June enabled their direction, each separately. Code 265 at both ends, code 264, a missing or unmatched zone, an unusable pickup time, or a disabled direction get no estimate, and the reason is recorded. 3. May fits the models, the preprocessing, and the frozen May mean baselines. June then decides in order. Step 1 keeps the passenger count only if the RMSE with it is strictly lower when the count is supplied, and at most 0.25 USD higher when the count is absent in the source or deliberately withheld. Step 2 enables a direction with at least 300 trips on at least 20 distinct June dates only if the internal RMSE rises by at most 0.25 USD and the direction RMSE is strictly below its constant baseline and below 10 USD. Step 3 keeps the candidates at most 0.25 USD above the best RMSE on internal trips, then the one that serves the most eligible June trips, then the lower RMSE on the common trips, then the preference order recorded before the trials. The model, its inputs, and its directions are then frozen. 4. July tests the frozen model once, with an overall target of RMSE below 10 USD over the served eligible trips, and reports MAE, R², coverage, and refusal counts by reason beside it.](diagrams/m6-1-prediction-specification.svg)](diagrams/m6-1-prediction-specification.svg)

[Editable Excalidraw source](diagrams/m6-1-prediction-specification.excalidraw).

The service is `exo5_ml_prediction_service`. It reads the cleaned Parquet in RustFS through
[interface I9](architecture.md#interfaces) and never reads the warehouse
([D5](architecture.md#decisions)). Training saves the model in `exo5_ml_prediction_service/models/`,
and the inference script loads it from there ([I10](architecture.md#interfaces),
[D9](architecture.md#decisions)). [Exercise 5](instructions/instructions.pdf#page=3) of the
assignment asks for the price paid as the target, an RMSE below 10, and training and inference as
Python scripts. The [published row](cleaned-data-contract.md#published-row) of the contract
defines every field named below.

## Scenario and Target

At pickup, a passenger gives a destination and asks what the trip will cost. The estimate is in
US dollars.

The target is `total_amount` as recorded by the TLC. It is not `fare_amount` or a sum rebuilt
from the fare components. The recorded total excludes cash tips.

## Inputs Known at Pickup

| Input | Requirement | Use in historical data |
|---|---|---|
| Local pickup date and time | Required | `tpep_pickup_datetime`, in New York local time. Hour of day and day of week can be derived from it without asking the passenger |
| Pickup zone | Required | `PULocationID` |
| Announced destination zone | Required | `DOLocationID`, as a proxy. It records the actual drop-off, not what the passenger announced |
| Passenger count | Optional | `passenger_count` when supplied. Its absence is represented as unknown, distinct from a recorded zero |

A missing destination means no estimate. A missing passenger count does not prevent an estimate.
Missing or unusable local pickup date and time also mean no estimate.

The actual distance, the drop-off time, the elapsed duration, the metered fare, the tip, and the
other final charges are not inputs, because none of them is known when the passenger asks. At
inference, the final price is unknown by design and is not an input either.

## Which Requests Receive an Estimate

A zone key is an identified geographic zone when it matches a zone of the TLC lookup other than
264 (Unknown) and 265 (Outside of NYC). A missing key and an unmatched key are never identified,
as the contract states for [codes and zones](cleaned-data-contract.md#codes-and-zones).

Three categories of trips can receive an estimate. Internal trips have two identified geographic
zones. Inbound trips have pickup 265 and an identified destination zone. Outbound trips have an
identified pickup zone and destination 265. Inbound and outbound trips are the two directions, and
June enables each one separately in [Step 2](#step-2-trips-with-one-end-outside-nyc).

| Trip at pickup | Prediction rule |
|---|---|
| Two identified geographic zones | Estimate using the local pickup date and time, pickup zone, and announced destination zone |
| Pickup 265 and an identified destination | Estimate with the same inputs only if inbound trips were enabled in June |
| Identified pickup and destination 265 | Estimate with the same inputs only if outbound trips were enabled in June |
| Both endpoints 265, either endpoint missing, unmatched, or 264, unusable pickup time, or a disabled direction | Return no estimate. Record the reason separately from the prediction inputs |

## Training, Validation, and Test Months

The certified cleaned Parquet is read from RustFS under the
[M3.3 reader contract](../exo2_data_ingestion/README.md#reading-a-cleaned-month). Trips are
assigned to a dataset by their actual local pickup date, not by `source_month`.

| Dataset | Trips | Use |
|---|---|---|
| Training | May 2026 pickups | Fit the models and any preprocessing learned from the data |
| Validation | June 2026 pickups | Compare the baseline, the candidates, and the input choices on the same eligible trips |
| Test | July 2026 pickups | Evaluate the chosen model once, after all choices are fixed. July never tunes the model or the filters |

Before the choices are frozen, only the May and June partitions are read. After the freeze, the
July pickups are selected across all three partitions. A May or June pickup found late in the July
partition never goes back into training or validation. The three files hold
[77 pickups outside their file month](cleaned-data-contract.md#measured-baseline). The July score
comes from trips that played no part in any choice.

## Eligible Trips

The eligible trips of a dataset are those that remain after the exclusions below. Trips refused
for their zones stay eligible. The exclusions apply to the three supervised datasets only, and the
cleaned Parquet stays unchanged. They are counted per dataset, so by actual local pickup month,
except the trips without a usable pickup time.

A recorded total of zero is kept. A negative total excludes the trip from training, validation,
and testing. The three source files hold
[43,888 negative totals](cleaned-data-contract.md#measured-baseline), and M6.2 reports how many it
excludes in each month. The sign alone does not establish an error or a refund. This filter
defines which trips the scores describe. It does not require the final amount to be known at
pickup.

A trip with `total_amount IS NULL` is excluded from all three datasets, including the baseline
calculations. It is counted separately from the negative totals. Its label is never replaced by
zero or rebuilt from the fare components.

In historical data, a pickup time is unusable when `tpep_pickup_datetime` is NULL or carries the
contract flag `ambiguous_local_time:tpep_pickup_datetime` or
`nonexistent_local_time:tpep_pickup_datetime`. The contract defines both flags under
[time and duration](cleaned-data-contract.md#time-and-duration), and notes there that May, June,
and July 2026 contain no clock change. A trip with an unusable pickup time is excluded from
training, validation, and testing. It cannot be assigned to a month, so it is counted separately
for each partition read. Neither the file month nor the drop-off time replaces its pickup
timestamp. A trip therefore enters a dataset only when its pickup has one clear local time.

## Baselines

The baseline of internal trips predicts one price for every trip. That price is the arithmetic
mean of `total_amount` across the eligible May trips with two identified geographic zones. Trips
with a zero total and trips with an unknown passenger count stay in this mean. The mean is frozen
before validation. It is scored against the candidates on the same eligible June trips and
never recalculated on June or July. It is the estimate of a service that ignores every input of
the request.

Inbound and outbound trips each have their own constant baseline, defined in
[Step 2](#step-2-trips-with-one-end-outside-nyc). The baseline of internal trips does not replace
them.

## Metrics

Root mean squared error (RMSE), in US dollars, is the only error metric used for selection. The
exercise sets a target below 10 USD.

Mean absolute error (MAE) and R² describe the predictions. Neither changes a threshold, enables a
direction, or breaks a tie. MAE gives the average absolute error in US dollars. RMSE squares each
error before averaging, so a few large errors raise it more than they raise MAE. A large gap
between RMSE and MAE is a reason to inspect the larger errors.

R² is one minus the sum of squared prediction errors divided by the sum of squared deviations from
the observed mean, both over the same scored trips. This observed mean serves scoring only, and
the baseline still predicts the frozen May mean. R² can be negative. It is undefined when fewer
than two trips are scored or when all their observed totals are equal.

```text
RMSE = sqrt(mean((observed - predicted)^2))
MAE  = mean(abs(observed - predicted))
R²   = 1 - sum((observed - predicted)^2) / sum((observed - mean(observed))^2)
```

For each June candidate and each category, M6.2 reports the columns below. Candidates and
baselines are compared on the same trips.

| Column | Definition |
|---|---|
| Eligible trips | Eligible trips of the category |
| Served trips | Eligible trips that receive an estimate |
| Coverage | Served trips divided by eligible trips |
| RMSE | Root mean squared error over the served trips, in US dollars |
| MAE | Mean absolute error over the served trips, in US dollars |
| R² | Coefficient of determination over the served trips |

A category with eligible trips but none served has zero coverage and no error scores. A category
without eligible trips has an undefined coverage. The July test reports the same columns for the
frozen model, by category and overall, with the two overall coverage figures below.

### Overall Coverage

Two figures describe coverage across categories, in June for each candidate and in July for the
frozen model. Servable coverage shows how well the service answers within the three categories it
can serve. Dataset coverage shows how much of the dataset it answers.

| Figure | Definition |
|---|---|
| Servable coverage | Served trips divided by the eligible trips of the three categories, internal, inbound, and outbound |
| Dataset coverage | Served trips divided by all eligible trips of the dataset |

The denominator of dataset coverage adds the trips refused for their zones, with code 264, a missing
or unmatched key, or 265 at both ends. The trips of a disabled direction belong to both
denominators. Refusal counts by reason are reported beside both figures.

Neither figure changes the selection. Rule 2 of [Step 3](#step-3-selection-of-one-model) ranks the
candidates by the number of eligible June trips they serve, and both denominators are the same for
every candidate.

## June Decisions

June fixes the choices in three steps, in this order. Step 1 decides on the passenger count,
Step 2 on trips with one end outside NYC, and Step 3 selects one model.

A candidate is a model family. M6.2 lists the candidates and records their preference order
before the trials, so before any June score is computed. Steps 1 and 2 run separately for each
candidate. Every candidate uses the same May training cohorts, the same June validation cohorts,
and the same decision thresholds. Decisions are never voted or averaged across candidates, so one
candidate can keep the passenger count or support a direction that another candidate does not.

### Step 1. Passenger Count on Internal Trips

Both endpoints of every trip in this step match geographic zones in the TLC lookup. Missing and
unmatched keys, 264, and 265 stay out of both training and validation. Two versions of the same
model are fitted on the same May trips. Both use the time, the pickup zone, and the destination
zone, and only one also uses the passenger count.

The two versions are compared on the same June trips within each group below. For each group,
M6.2 reports the trip count, both RMSEs, and their difference in US dollars. The difference is the
RMSE with the optional input minus the RMSE without it.

1. **Count supplied.** The trips have a non-NULL `passenger_count`, a recorded zero included,
    because the contract keeps a recorded zero as a value
    ([missing values and zeros](cleaned-data-contract.md#missing-values-and-zeros)). The difference
    must be strictly below zero. A tie is not an improvement.
2. **Count absent in the source.** The trips have `passenger_count IS NULL`. The difference must be
    at most 0.25 USD. All [2,938,598 Flex Fare trips](cleaned-data-contract.md#measured-baseline)
    across the three files lack this field.
3. **Count deliberately withheld.** The trips are those of the first comparison, with every
    non-NULL count, zeros included, hidden at prediction time. The difference must be at most
    0.25 USD.

The passenger count is kept only if all three June criteria pass separately. The groups are never
averaged. If any criterion fails, the model without passenger count is used. The choice is frozen
either way, and the selected model becomes the reference for Step 2. So a model that uses the
count must do strictly better when the passenger gives it, and lose at most 0.25 USD of RMSE when
the count is missing or withheld.

### Step 2. Trips with One End Outside NYC

Only now do the eligible May trips with code 265 at one endpoint and an identified geographic zone
at the other join the training trips. The extended model is fitted with the passenger-count choice
and the model settings of Step 1. The passenger-count comparison is not reopened for these trips.
June applies three checks.

- **Existing coverage.** The reference model of Step 1 and the extended model are scored on
    exactly the same June trips with two identified geographic zones. If the extended model raises
    RMSE by more than 0.25 USD, the original model stays and the extension is not enabled.
- **Outbound trips.** For an identified pickup zone and destination 265, the extended model is
    compared with a constant prediction, the mean eligible outbound `total_amount` from May.
- **Inbound trips.** For pickup 265 and an identified destination zone, the constant prediction is
    the mean eligible inbound `total_amount` from May.

Before the June scores are looked at, eligible trips and distinct local pickup dates are counted
separately for each direction. A direction needs at least **300 trips on at least 20 distinct June
dates**. If either minimum is missed, the direction is marked **insufficient data** and stays
disabled. Inbound and outbound trips are never pooled to meet either minimum.

A direction that meets both minimums is enabled only if the existing-coverage check passes and its
RMSE is strictly below both the RMSE of its constant baseline and 10 USD. M6.2 reports the trip and
date counts, both RMSEs for each direction evaluated, and the number of trips newly covered. If
neither direction qualifies, the Step 1 model stays. Trips with 265 at both ends are counted
separately and receive no estimate. A missing key, an unmatched key, or code 264 at either end
still means no estimate.

A direction opens only when it has enough June trips, beats its constant May baseline, stays below
10 USD of RMSE, and costs internal trips at most 0.25 USD of RMSE.

### Step 3. Selection of One Model

Each candidate is scored in Step 3 with the model it would serve in July. That model is its
extended model when Step 2 enabled at least one of its directions, and its Step 1 model otherwise.
It gives the RMSE on internal trips in rule 1, the scores in each category, and the RMSE on the
common trips in rule 3. The comparison is about what each candidate would deliver to passengers, so
it scores the model that would answer them.

For each candidate, M6.2 records its passenger-count decision and the directions it supports. June
RMSE is compared on the same trips within each of the three categories, internal, inbound, and
outbound. A candidate that does not serve a category is reported as unsupported there, not as zero
error. The number of trips served is reported with the servable coverage and the dataset coverage,
whose denominators are defined under [overall coverage](#overall-coverage) and are the same for
every candidate. Candidates are never ranked by an overall RMSE computed on different sets of trips.

One final model is selected, not a different winner for each category. These rules apply in order:

1. Find the lowest candidate RMSE on the same June trips with two identified geographic zones.
    Keep every candidate whose RMSE on those trips is at most 0.25 USD above that minimum. Compare
    unrounded scores.
2. Among those candidates, choose the one that serves the most eligible June trips. Each trip
    counts once, and outside-NYC trips count only in the directions that the candidate qualified to
    serve.
3. If coverage is equal, choose the candidate with the lower RMSE on the common trips of rule 1.
    If both coverage and RMSE are equal, use the candidate preference order recorded before the
    trials.

Coverage decides between the candidates whose RMSE on internal trips is within 0.25 USD of the
best. The selected model, its inputs, and its supported directions are frozen before the
July test. The overall July target remains an RMSE below 10 USD.

## Value of the Destination

The value of knowing the destination is measured once, on the selected model, after Step 3. M6.2
refits that model on the same May trips with the same settings, removing the destination and every
feature derived from it, including any pair of pickup and destination zones. The comparison uses
the same June internal trips. The result is descriptive. It feeds no decision and is reported
beside the June scores of the selected model. This test measures the value of the recorded drop-off
as a proxy. It does not change the service requirement for an announced destination, and it does
not measure the effect of a passenger who changes destination.

## July Test

The model and its input columns are frozen before testing. If at least one direction qualified,
the tested extended model serves internal trips and the enabled directions only. Otherwise the
Step 1 model serves internal trips only. No model is selected or refitted using July outcomes.

For every estimate, `passenger_count` is an input only if the frozen model retained it. The input
is then the supplied count, including zero, or its unknown state. Otherwise the field is left out
of the model inputs. The target, the trip outcome, and any reader or evaluation marker are never
inputs.

For evaluation, the observed `total_amount` and the predicted amount stay separate from the model
inputs. Each served, eligible July trip contributes exactly one pair of observed and predicted
amounts. Overall RMSE, MAE, and R² are computed directly from those pairs. Category scores are
never averaged, and a deliberately masked copy never counts as a second trip. The servable
coverage and the dataset coverage, defined under [overall coverage](#overall-coverage), are
reported with their denominators, and refusal counts by reason are reported beside the scores.

## Limits

`DOLocationID` is the recorded drop-off. It stands in for the destination that the passenger
announces, so the scores describe estimates made from the place where each trip ended.

The target excludes cash tips, and an estimate never covers a tip that the passenger pays in cash.

The RMSE below 10 USD is a target, not a result. Only the July test of M6.2 shows whether the
frozen model reaches it.

The 0.25 USD margins and the minimum of 300 trips on 20 distinct dates are project choices. They
are neither statistical guarantees nor requirements of the assignment.

## Handoffs

M6.1 defines the target, the inputs, the eligibility rules, the baselines, and the evaluation
protocol. M6.2 computes the baselines, trains the models, and reports the measured scores. M6.3
owns the saved model and the inference script ([I10](architecture.md#interfaces)).
