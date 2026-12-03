-- 1. Count complaints by type to find the most common issues.
SELECT complaint_type, COUNT(*) AS total
FROM complaints
GROUP BY complaint_type
ORDER BY total DESC
LIMIT 10;

-- 2. Join agencies and complaints to compare average resolution time.
SELECT a.agency_name, COUNT(c.resolution_hours) AS closed_requests,
       ROUND(AVG(c.resolution_hours), 2) AS avg_hours
FROM complaints c
JOIN agencies a ON c.agency_id = a.agency_id
GROUP BY a.agency_name
ORDER BY avg_hours DESC NULLS LAST;

-- 3. Rank complaint types inside each borough by their number of requests.
WITH counts AS (
    SELECT borough, complaint_type, COUNT(*) AS total
    FROM complaints
    GROUP BY borough, complaint_type
)
SELECT borough, complaint_type, total,
       RANK() OVER (PARTITION BY borough ORDER BY total DESC) AS rank_in_borough
FROM counts
ORDER BY borough, rank_in_borough;

-- 4. Count complaints by month to see trends over time.
SELECT DATE_TRUNC('month', created_date) AS month, COUNT(*) AS total
FROM complaints
GROUP BY DATE_TRUNC('month', created_date)
ORDER BY month;

-- 5. Count complaints by borough and by current status.
SELECT borough, status, COUNT(*) AS total
FROM complaints
GROUP BY borough, status
ORDER BY total DESC;
