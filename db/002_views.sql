-- Seat availability is derived from capacity and reservations; it is never stored.
CREATE OR REPLACE VIEW v_flight_seat_availability AS
SELECT f.flight_id,
       f.aircraft_id,
       a.capacity,
       COUNT(r.reservation_id)::INTEGER      AS seats_reserved,
       a.capacity - COUNT(r.reservation_id)  AS seats_available
FROM flight f
JOIN aircraft a ON a.aircraft_id = f.aircraft_id
LEFT JOIN reservation r ON r.flight_id = f.flight_id
GROUP BY f.flight_id, a.aircraft_id;

-- Unreserved seats per flight. Always filter by flight_id.
CREATE OR REPLACE VIEW v_flight_open_seats AS
SELECT f.flight_id, s.seat_id, s.seat_number
FROM flight f
JOIN seat s ON s.aircraft_id = f.aircraft_id
WHERE NOT EXISTS (
    SELECT 1 FROM reservation r
    WHERE r.flight_id = f.flight_id AND r.seat_id = s.seat_id
);
