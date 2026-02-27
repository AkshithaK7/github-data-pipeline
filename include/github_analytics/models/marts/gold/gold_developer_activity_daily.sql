WITH pushes AS (
    SELECT
        user_name,
        DATE_TRUNC('day', created_at)       AS activity_date,
        COUNT(*)                            AS push_count,
        COUNT(DISTINCT repo_name)           AS repos_pushed_to
    FROM {{ ref('silver_push_events') }}
    GROUP BY 1, 2
),

prs AS (
    SELECT
        user_name,
        DATE_TRUNC('day', created_at)                           AS activity_date,
        COUNT(*) FILTER (WHERE pr_action = 'opened')            AS prs_opened,
        COUNT(*) FILTER (WHERE pr_action = 'merged')            AS prs_merged,
        COUNT(DISTINCT repo_name)                               AS repos_with_pr_activity
    FROM {{ ref('silver_pr_events') }}
    GROUP BY 1, 2
),

all_dev_dates AS (
    SELECT user_name, activity_date FROM pushes
    UNION
    SELECT user_name, activity_date FROM prs
)

SELECT
    d.user_name,
    d.activity_date,
    COALESCE(p.push_count,              0)  AS push_count,
    COALESCE(p.repos_pushed_to,         0)  AS repos_pushed_to,
    COALESCE(pr.prs_opened,             0)  AS prs_opened,
    COALESCE(pr.prs_merged,             0)  AS prs_merged,
    COALESCE(pr.repos_with_pr_activity, 0)  AS repos_with_pr_activity,
    COALESCE(p.push_count, 0)
        + COALESCE(pr.prs_opened, 0)        AS total_contributions
FROM all_dev_dates d
LEFT JOIN pushes p  USING (user_name, activity_date)
LEFT JOIN prs    pr USING (user_name, activity_date)
