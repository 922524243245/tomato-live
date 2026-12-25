# Tomato Live
Run (Java 17): Eclipse > Import > Existing Maven Projects > run App.java. Docs: http://localhost:8080/docs

Environment: EVAL_ENABLED=true, WEBHOOK_SECRET=whsec_aiopen_r2_test, JWT_SECRET, ADMIN_PASSWORD (optional)

Tracking: SSE at GET /api/orders/{id}/track (Bearer token).

Order body: {"restaurant_id":"...","total":250,"lat":11.0,"lng":78.0} with Idempotency-Key header.

Design
- Double assignment: offers and accepts are synchronized; capacity is reserved when the offer is made.
- Late accept: the offer is expired, so the API returns 409.
- Location writes: in memory, O(1). To scale, move to Redis GEO and use DB row locks for orders.

Limits: single instance, data lost on restart, rule-based support (no LLM).
