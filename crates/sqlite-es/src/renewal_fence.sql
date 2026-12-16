SELECT EXISTS (
    SELECT 1 FROM events AS claim
    CROSS JOIN (
        SELECT sequence, event_type, payload FROM events
        WHERE aggregate_type = 'job' AND aggregate_id = ?1
        ORDER BY sequence DESC LIMIT 1
    ) AS latest
    WHERE claim.aggregate_type = 'job' AND claim.aggregate_id = ?1
      AND claim.sequence = ?2 AND claim.event_type = 'JobClaimed'
      AND latest.sequence = ?3
      AND (latest.sequence = claim.sequence OR (
          latest.event_type = 'JobLeaseRenewed'
          AND json_extract(latest.payload, '$.LeaseRenewed.claim_id') =
              json_extract(claim.payload, '$.Claimed.claim_id')
      ))
) AS "held!: bool"
