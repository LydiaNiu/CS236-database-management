-- Phase 3 insert form setup: a counter that hands out unique numbers for new requests.
-- New requests get source = 'WEB' and uid = 'WEB_<number>', so they can never collide with
-- the NYC or LA ids. A sequence is safe when two people submit at the same moment: each
-- call to nextval() returns a different number. Safe to run more than once.
CREATE SEQUENCE IF NOT EXISTS web_request_seq START 1;
