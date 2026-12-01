-- Rules the schema cannot express (see docs/business-rules.md: R5, R6, R7, R11,
-- departure/arrival vs slot times, capacity vs seat rows). Each row counts
-- violations of one rule; a healthy database returns 0 for every row. The Phase 4/5
-- experiments reuse this view to detect correctness violations after concurrent runs.
CREATE OR REPLACE VIEW v_integrity_check AS
SELECT 'R5 reserved seat not on flight aircraft' AS check_name, COUNT(*) AS violations
FROM reservation r
JOIN flight f ON f.flight_id = r.flight_id
JOIN seat s ON s.seat_id = r.seat_id
WHERE s.aircraft_id <> f.aircraft_id
UNION ALL
SELECT 'R6 flight without exactly one DEPARTURE and one ARRIVAL slot', COUNT(*)
FROM flight f
WHERE (SELECT COUNT(*) FROM airport_slot s
       WHERE s.flight_id = f.flight_id AND s.operation_type = 'DEPARTURE') <> 1
   OR (SELECT COUNT(*) FROM airport_slot s
       WHERE s.flight_id = f.flight_id AND s.operation_type = 'ARRIVAL') <> 1
UNION ALL
SELECT 'R7 slot airport does not match flight origin/destination', COUNT(*)
FROM airport_slot s
JOIN flight f ON f.flight_id = s.flight_id
WHERE (s.operation_type = 'DEPARTURE' AND s.airport_id <> f.origin_airport_id)
   OR (s.operation_type = 'ARRIVAL'   AND s.airport_id <> f.destination_airport_id)
UNION ALL
SELECT 'flight times do not match slot start times', COUNT(*)
FROM flight f
JOIN airport_slot d ON d.flight_id = f.flight_id AND d.operation_type = 'DEPARTURE'
JOIN airport_slot a ON a.flight_id = f.flight_id AND a.operation_type = 'ARRIVAL'
WHERE d.slot_start <> f.departure_at OR a.slot_start <> f.arrival_at
UNION ALL
SELECT 'R11 aircraft on overlapping flights', COUNT(*)
FROM flight f1
JOIN flight f2 ON f1.aircraft_id = f2.aircraft_id AND f1.flight_id < f2.flight_id
WHERE tstzrange(f1.departure_at, f1.arrival_at, '[)') && tstzrange(f2.departure_at, f2.arrival_at, '[)')
UNION ALL
SELECT 'D7 aircraft capacity differs from seat row count', COUNT(*)
FROM aircraft a
WHERE a.capacity <> (SELECT COUNT(*) FROM seat s WHERE s.aircraft_id = a.aircraft_id);
