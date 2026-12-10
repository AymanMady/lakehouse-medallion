# Star schema vs one big table

## Star schema

Facts in the centre, dimensions around. Clear grain, reusable dimensions, small
storage, consistent definitions across reports.

## One big table (OBT)

Facts pre-joined with all their attributes. Simple for BI tools and fast on
columnar engines, but duplicates attributes and must be rebuilt when a
dimension changes.

## Practical approach

Model a star schema as the source of truth, then publish denormalised marts
(OBT) for the dashboards that need them, generated from the star.

## Always state the grain

Write the grain at the top of each fact model: "one row per order line",
"one row per customer per day".
