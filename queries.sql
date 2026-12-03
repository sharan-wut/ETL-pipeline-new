-- NYC 311 ETL Pipeline - Business Analysis Queries
-- Run these after executing: python main.py
-- Command: psql -U postgres -d nyc311 -f queries.sql
--
-- The pipeline uses the official NYC 311 Public API. Because that API only
-- looks up known service request numbers, this table contains the requests
-- listed in data/sr_numbers.txt.
--
-- Resolution time uses ResolutionActionUpdatedDate as an approximate close
-- date for requests marked Closed. The official API does not publish a
-- separate close-date field.


-- 1. Which complaint types occur most frequently?
-- Business use: Identify the issues that generate the highest volume of 311 requests.
SELECT
    complaint_type,
    COUNT(*) AS total_complaints
FROM complaints
GROUP BY complaint_type
ORDER BY total_complaints DESC
LIMIT 10;


-- 2. How many complaints are reported in each borough?
-- Business use: Compare demand for city services across the five boroughs.
SELECT
    borough,
    COUNT(*) AS total_complaints
FROM complaints
GROUP BY borough
ORDER BY total_complaints DESC;


-- 3. What is the average resolution time for each agency?
-- Business use: Compare agency responsiveness and identify slower agencies.
SELECT
    a.agency_name,
    COUNT(c.unique_key) AS total_complaints,
    COUNT(c.resolution_hours) AS closed_complaints,
    ROUND(AVG(c.resolution_hours), 2) AS average_resolution_hours
FROM complaints AS c
JOIN agencies AS a
    ON c.agency_id = a.agency_id
GROUP BY a.agency_name
ORDER BY average_resolution_hours DESC NULLS LAST;


-- 4. What are the most common complaint types within each borough?
-- Business use: Rank local complaint priorities inside every borough.
-- RANK() is a window function that restarts for each borough.
WITH complaint_counts AS (
    SELECT
        borough,
        complaint_type,
        COUNT(*) AS total_complaints
    FROM complaints
    GROUP BY borough, complaint_type
)
SELECT
    borough,
    complaint_type,
    total_complaints,
    RANK() OVER (
        PARTITION BY borough
        ORDER BY total_complaints DESC
    ) AS rank_in_borough
FROM complaint_counts
ORDER BY borough, rank_in_borough;


-- 5. How do complaint volumes change over time?
-- Business use: Detect monthly trends, seasonal patterns, and unusual spikes.
SELECT
    DATE_TRUNC('month', created_date) AS complaint_month,
    COUNT(*) AS total_complaints
FROM complaints
GROUP BY DATE_TRUNC('month', created_date)
ORDER BY complaint_month;


-- 6. Which agencies receive the highest number of complaints?
-- Business use: Identify the agencies with the greatest workload.
SELECT
    a.agency_name,
    COUNT(*) AS total_complaints
FROM complaints AS c
JOIN agencies AS a
    ON c.agency_id = a.agency_id
GROUP BY a.agency_name
ORDER BY total_complaints DESC
LIMIT 10;


-- 7. How do average resolution times compare between complaint types?
-- Business use: Find complaint categories that take unusually long to resolve.
-- Only complaint types with at least five closed complaints are compared so
-- that a single unusually slow case does not distort the result.
SELECT
    complaint_type,
    COUNT(resolution_hours) AS closed_complaints,
    ROUND(AVG(resolution_hours), 2) AS average_resolution_hours
FROM complaints
WHERE resolution_hours IS NOT NULL
GROUP BY complaint_type
HAVING COUNT(resolution_hours) >= 5
ORDER BY average_resolution_hours DESC;


-- 8. What is the current status of the looked-up service requests?
-- Business use: Show how many requests are Open, In Progress, Closed, or
-- Cancelled at the time the API was called.
SELECT
    status,
    COUNT(*) AS total_requests
FROM complaints
GROUP BY status
ORDER BY total_requests DESC;
