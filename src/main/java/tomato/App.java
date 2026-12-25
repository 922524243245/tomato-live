package tomato;

import com.fasterxml.jackson.databind.*;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.*;

@SpringBootApplication
@RestController
@RequestMapping("/api")
public class App {
  public static void main(String[] args) { SpringApplication.run(App.class, args); }

  static class User { String id, role, name, hash; double lat, lng; long seen; int capacity = 2, load; }
  static class Order {
    String id, customer, restaurant, rider, status = "PLACED", offerId, offered;
    double total, lat, lng; boolean paid; long created = now(), readyAt, expires;
    Set<String> tried = new HashSet<>();
  }
  static class Err extends RuntimeException { final int code; Err(int c, String m) { super(m); code = c; } }

  // In-memory store. All order/rider changes are synchronized on this object.
  final Map<String, User> users = new ConcurrentHashMap<>();
  final Map<String, Order> orders = new ConcurrentHashMap<>();
  final Map<String, String> idem = new HashMap<>();
  final Set<String> events = new HashSet<>();
  final Map<String, List<SseEmitter>> subs = new ConcurrentHashMap<>();
  final BlockingQueue<String> queue = new LinkedBlockingQueue<>();
  final ExecutorService pusher = Executors.newSingleThreadExecutor();
  final ObjectMapper json = new ObjectMapper();
  final String jwtSecret = env("JWT_SECRET", UUID.randomUUID().toString());
  final String hookSecret = env("WEBHOOK_SECRET", "whsec_aiopen_r2_test");

  public App() {
    if (System.getenv("ADMIN_PASSWORD") != null) create("admin", "admin", System.getenv("ADMIN_PASSWORD"));
    Thread worker = new Thread(() -> {
      while (true) try { dispatch(queue.take()); }
        catch (InterruptedException e) { return; }
        catch (Exception e) { e.printStackTrace(); }
    });
    worker.setDaemon(true); worker.start();
    Executors.newSingleThreadScheduledExecutor().scheduleAtFixedRate(this::sweep, 1, 1, TimeUnit.SECONDS);
  }

  // ---------- auth (M1) ----------
  @PostMapping("/auth/register")
  public synchronized Map<String, Object> register(@RequestBody Map<String, Object> b) {
    String role = str(b, "role"), name = str(b, "name"), pw = str(b, "password");
    if (!List.of("customer", "restaurant", "rider").contains(role)) throw new Err(400, "invalid role");
    if (find(name) != null) throw new Err(409, "name taken");
    User u = create(role, name, pw);
    if (role.equals("restaurant")) { u.lat = num(b, "lat"); u.lng = num(b, "lng"); }
    return Map.of("id", u.id, "token", token(u));
  }

  @PostMapping("/auth/login")
  public Map<String, Object> login(@RequestBody Map<String, Object> b) {
    User u = find(str(b, "name"));
    if (u == null || !same(u.hash, hmac(jwtSecret, str(b, "password")))) throw new Err(401, "bad credentials");
    return Map.of("id", u.id, "token", token(u));
  }

  @PostMapping("/eval/actors")
  public synchronized Map<String, Object> actors(@RequestBody JsonNode b) {
    if (!"true".equals(System.getenv("EVAL_ENABLED"))) throw new Err(404, "not found");
    Map<String, Object> out = new LinkedHashMap<>();
    for (String role : List.of("rider", "restaurant", "customer")) {
      List<Map<String, Object>> list = new ArrayList<>();
      for (int i = 0; i < b.path(role + "s").asInt(); i++) {
        User u = create(role, null, null);
        u.lat = b.path("near").path("lat").asDouble(); u.lng = b.path("near").path("lng").asDouble();
        u.capacity = b.path("rider_capacity").asInt(2); u.seen = now();
        Map<String, Object> m = new LinkedHashMap<>(Map.of("id", u.id, "token", token(u)));
        if (role.equals("rider")) m.put("capacity", u.capacity);
        list.add(m);
      }
      out.put(role + "s", list);
    }
    return out;
  }

  // ---------- orders (M2) ----------
  @PostMapping("/orders")
  public synchronized ResponseEntity<Object> place(@RequestHeader(value = "Authorization", required = false) String auth,
      @RequestHeader("Idempotency-Key") String key, @RequestBody JsonNode b) {
    User c = user(auth, "customer");
    String k = c.id + ":" + key;
    if (idem.containsKey(k)) return ResponseEntity.ok(view(orders.get(idem.get(k))));
    User r = users.get(b.has("restaurant_id") ? b.get("restaurant_id").asText() : b.path("restaurantId").asText());
    if (r == null || !r.role.equals("restaurant")) throw new Err(400, "unknown restaurant_id");
    double total = b.path("total").asDouble();
    for (JsonNode i : b.path("items")) if (!b.has("total")) total += i.path("price").asDouble() * i.path("qty").asInt(1);
    if (total <= 0) throw new Err(400, "total or priced items required");
    Order o = new Order();
    o.id = UUID.randomUUID().toString(); o.customer = c.id; o.restaurant = r.id; o.total = total;
    o.lat = b.path("lat").asDouble(r.lat + 0.01); o.lng = b.path("lng").asDouble(r.lng + 0.01);
    orders.put(o.id, o); idem.put(k, o.id);
    return ResponseEntity.status(201).body(view(o));
  }

  @PostMapping("/orders/{id}/status")
  public synchronized Object status(@RequestHeader(value = "Authorization", required = false) String auth,
      @PathVariable("id") String id, @RequestBody Map<String, Object> b) {
    User u = user(auth); Order o = visible(u, id); String to = str(b, "status"), from = o.status;
    boolean legal = switch (to) {
      case "ACCEPTED" -> from.equals("PLACED");
      case "READY" -> from.equals("ACCEPTED");
      case "PICKED_UP" -> from.equals("READY") && o.rider != null;
      case "DELIVERED" -> from.equals("PICKED_UP");
      case "CANCELLED" -> from.equals("PLACED") || from.equals("ACCEPTED") && !u.role.equals("customer")
          || from.equals("READY") && u.role.equals("admin");
      default -> false;
    };
    String needed = to.equals("PICKED_UP") || to.equals("DELIVERED") ? "rider" : "restaurant";
    if (!u.role.equals("admin") && !to.equals("CANCELLED") && !u.role.equals(needed)) throw new Err(403, "not allowed");
    if (to.equals("CANCELLED") && u.role.equals("rider")) throw new Err(403, "not allowed");
    if (!legal) throw new Err(409, "illegal transition " + from + " -> " + to);
    if (to.equals("ACCEPTED") && !o.paid) throw new Err(409, "payment pending");
    o.status = to;
    if (to.equals("READY")) { o.readyAt = now(); queue.add(o.id); }
    if (to.equals("DELIVERED") || to.equals("CANCELLED")) {
      release(o);
      if (o.rider != null) users.get(o.rider).load--;
    }
    push(o);
    return view(o);
  }

  @GetMapping("/orders/{id}")
  public synchronized Object get(@RequestHeader(value = "Authorization", required = false) String auth, @PathVariable("id") String id) {
    return view(visible(user(auth), id));
  }

  // ---------- riders and dispatch (M3, M4) ----------
  @PostMapping("/riders/{id}/location")
  public synchronized Object location(@RequestHeader(value = "Authorization", required = false) String auth,
      @PathVariable("id") String id, @RequestBody Map<String, Object> b) {
    User u = self(auth, id);
    double lat = num(b, "lat"), lng = num(b, "lng");
    if (Math.abs(lat) > 90 || Math.abs(lng) > 180) throw new Err(400, "invalid coordinates");
    u.lat = lat; u.lng = lng; u.seen = now();
    orders.values().stream().filter(o -> id.equals(o.rider) && !done(o)).forEach(this::push);
    return Map.of("ok", true);
  }

  @GetMapping("/riders/{id}/offers")
  public synchronized Object offers(@RequestHeader(value = "Authorization", required = false) String auth, @PathVariable("id") String id) {
    self(auth, id);
    return Map.of("offers", orders.values().stream().filter(o -> id.equals(o.offered) && o.expires > now())
        .map(o -> Map.of("offer_id", o.offerId, "order_id", o.id)).toList());
  }

  @PostMapping("/riders/{id}/offers/{offerId}/accept")
  public synchronized Object accept(@RequestHeader(value = "Authorization", required = false) String auth,
      @PathVariable("id") String id, @PathVariable("offerId") String offerId) {
    self(auth, id);
    Order o = orders.values().stream().filter(x -> offerId.equals(x.offerId)).findFirst()
        .orElseThrow(() -> new Err(409, "offer expired"));
    if (id.equals(o.rider)) return view(o); // repeat accept
    if (!id.equals(o.offered) || o.expires <= now() || !o.status.equals("READY")) throw new Err(409, "offer expired");
    o.rider = id; o.offered = null; // load was already reserved at offer time
    push(o);
    return view(o);
  }

  synchronized void dispatch(String id) {
    Order o = orders.get(id);
    if (o == null || !o.status.equals("READY") || o.rider != null || o.offered != null) return;
    User best = users.values().stream()
        .filter(u -> u.role.equals("rider") && now() - u.seen <= 60_000 && u.load < u.capacity && !o.tried.contains(u.id))
        .filter(u -> km(u, o) <= 5)
        .min(Comparator.comparingDouble(u -> km(u, o))).orElse(null);
    if (best == null) { o.tried.clear(); return; } // sweep retries
    best.load++; o.tried.add(best.id);
    o.offered = best.id; o.offerId = UUID.randomUUID().toString(); o.expires = now() + 30_000;
  }

  synchronized void sweep() {
    for (Order o : orders.values()) {
      if (o.offered != null && o.expires <= now()) release(o);
      if (o.status.equals("READY") && o.rider == null && o.offered == null && !queue.contains(o.id)) queue.add(o.id);
    }
  }

  void release(Order o) { if (o.offered != null) { users.get(o.offered).load--; o.offered = null; } }

  // ---------- live tracking (M5) ----------
  @GetMapping(value = "/orders/{id}/track", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
  public synchronized SseEmitter track(@RequestHeader(value = "Authorization", required = false) String auth, @PathVariable("id") String id) {
    Order o = visible(user(auth), id);
    SseEmitter e = new SseEmitter(0L);
    List<SseEmitter> list = subs.computeIfAbsent(id, x -> new CopyOnWriteArrayList<>());
    list.add(e);
    e.onCompletion(() -> list.remove(e)); e.onError(x -> list.remove(e));
    push(o);
    return e;
  }

  void push(Order o) {
    Map<String, Object> data = view(o);
    pusher.submit(() -> {
      for (SseEmitter e : subs.getOrDefault(o.id, List.of()))
        try { e.send(data); } catch (Exception x) { subs.get(o.id).remove(e); }
    });
  }

  // ---------- payments (M6) ----------
  @PostMapping("/payments/webhook")
  public synchronized Object webhook(@RequestHeader(value = "X-Signature", required = false) String sig,
      @RequestBody String raw) throws Exception {
    Map<String, String> p = new HashMap<>();
    for (String s : String.valueOf(sig).split(",")) { String[] a = s.split("=", 2); if (a.length == 2) p.put(a[0].trim(), a[1].trim()); }
    String t = p.getOrDefault("t", "");
    if (!t.matches("\\d{1,12}") || Math.abs(now() / 1000 - Long.parseLong(t)) > 300
        || !same(hex(mac(hookSecret, t + "." + raw)), p.getOrDefault("v1", ""))) throw new Err(401, "invalid signature");
    JsonNode n = json.readTree(raw);
    String eventId = n.path("id").asText();
    if (events.contains(eventId)) return Map.of("duplicate", true);
    if (!n.path("type").asText().equals("payment.succeeded")) return Map.of("ignored", true);
    Order o = orders.get(n.path("data").path("order_id").asText());
    if (o == null) throw new Err(404, "order not found");
    if (Math.abs(n.path("data").path("amount").asDouble() - o.total) > 0.001) throw new Err(400, "amount mismatch");
    events.add(eventId); o.paid = true; push(o);
    return Map.of("ok", true);
  }

  // ---------- support (M7): rule-based, answers only from tool results ----------
  @PostMapping("/support/ask")
  public synchronized Object ask(@RequestHeader(value = "Authorization", required = false) String auth, @RequestBody Map<String, Object> b) {
    Order o = visible(user(auth), str(b, "order_id"));
    String q = str(b, "question").toLowerCase(), reason = delayReason(o);
    String answer = "Your order status is " + o.status + ".";
    if (eta(o) != null) answer += " Estimated arrival in " + eta(o) + " minutes.";
    if (q.contains("late") || q.contains("delay")) answer += " Delay reason: " + reason + ".";
    return Map.of("answer", answer, "delay_reason", reason, "tool_calls", List.of("get_order", "get_eta", "classify_delay"));
  }

  String delayReason(Order o) {
    if (done(o) || now() - o.created < 30 * 60_000) return "NOT_LATE";
    if (!o.paid) return "PAYMENT_PENDING";
    if (o.readyAt == 0) return "RESTAURANT_PREPARING";
    return o.rider == null ? "NO_RIDER_AVAILABLE" : "RIDER_IN_TRANSIT";
  }

  // ---------- helpers ----------
  Map<String, Object> view(Order o) {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("id", o.id); m.put("status", o.status); m.put("total", o.total); m.put("paid", o.paid);
    m.put("rider_id", o.rider); m.put("eta_minutes", eta(o));
    if (o.rider != null) m.put("rider_location", Map.of("lat", users.get(o.rider).lat, "lng", users.get(o.rider).lng));
    return m;
  }
  Integer eta(Order o) {
    if (o.rider == null || done(o)) return null;
    User r = users.get(o.rider), s = users.get(o.restaurant);
    double d = o.status.equals("PICKED_UP") ? km(r.lat, r.lng, o.lat, o.lng) : km(r, o) + km(s.lat, s.lng, o.lat, o.lng);
    return (int) Math.ceil(d / 20 * 60); // assumes 20 km/h
  }
  double km(User rider, Order o) { User s = users.get(o.restaurant); return km(rider.lat, rider.lng, s.lat, s.lng); }
  static double km(double a, double b, double c, double d) {
    double x = Math.toRadians(d - b) * Math.cos(Math.toRadians((a + c) / 2)), y = Math.toRadians(c - a);
    return Math.hypot(x, y) * 6371;
  }
  static boolean done(Order o) { return o.status.equals("DELIVERED") || o.status.equals("CANCELLED"); }
  static long now() { return System.currentTimeMillis(); }
  static String env(String k, String d) { return System.getenv().getOrDefault(k, d); }
  User create(String role, String name, String pw) {
    User u = new User(); u.id = UUID.randomUUID().toString(); u.role = role; u.name = name;
    if (pw != null) u.hash = hmac(jwtSecret, pw); // demo hashing; use BCrypt in production
    users.put(u.id, u); return u;
  }
  User find(String name) { return users.values().stream().filter(u -> name.equals(u.name)).findFirst().orElse(null); }
  Order visible(User u, String id) {
    Order o = orders.get(id);
    if (o == null) throw new Err(404, "order not found");
    if (!u.role.equals("admin") && !List.of(o.customer, o.restaurant, String.valueOf(o.rider)).contains(u.id)) throw new Err(403, "not your order");
    return o;
  }
  User self(String auth, String id) {
    User u = user(auth, "rider");
    if (!u.id.equals(id)) throw new Err(403, "not your account");
    return u;
  }
  User user(String auth, String role) {
    User u = user(auth);
    if (!u.role.equals(role)) throw new Err(403, role + " only");
    return u;
  }

  // ---------- JWT (HS256) ----------
  static final Base64.Encoder B64 = Base64.getUrlEncoder().withoutPadding();
  static byte[] mac(String key, String data) {
    try {
      Mac m = Mac.getInstance("HmacSHA256");
      m.init(new SecretKeySpec(key.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
      return m.doFinal(data.getBytes(StandardCharsets.UTF_8));
    } catch (Exception e) { throw new IllegalStateException(e); }
  }
  static String hmac(String k, String d) { return B64.encodeToString(mac(k, d)); }
  static String hex(byte[] b) { return HexFormat.of().formatHex(b); }
  static boolean same(String a, String b) { return a != null && MessageDigest.isEqual(a.getBytes(), b.getBytes()); }
  String token(User u) {
    String body = B64.encodeToString("{\"alg\":\"HS256\",\"typ\":\"JWT\"}".getBytes()) + "."
        + B64.encodeToString(("{\"sub\":\"" + u.id + "\",\"exp\":" + (now() / 1000 + 86400) + "}").getBytes());
    return body + "." + hmac(jwtSecret, body);
  }
  User user(String auth) {
    try {
      String[] p = auth.substring(7).split("\\.");
      if (!auth.startsWith("Bearer ") || !same(hmac(jwtSecret, p[0] + "." + p[1]), p[2])) throw new Err(401, "bad token");
      JsonNode n = json.readTree(Base64.getUrlDecoder().decode(p[1]));
      User u = users.get(n.path("sub").asText());
      if (u == null || n.path("exp").asLong() < now() / 1000) throw new Err(401, "bad token");
      return u;
    } catch (Exception e) { throw new Err(401, "missing or invalid token"); }
  }
  static String str(Map<String, Object> b, String k) {
    if (b.get(k) instanceof String s && !s.isBlank()) return s;
    throw new Err(400, k + " is required");
  }
  static double num(Map<String, Object> b, String k) {
    if (b.get(k) instanceof Number n) return n.doubleValue();
    throw new Err(400, k + " must be a number");
  }

  // ---------- one error format ----------
  @ExceptionHandler(Exception.class)
  public ResponseEntity<Object> error(Exception e) {
    int code = e instanceof Err x ? x.code : e instanceof org.springframework.web.ErrorResponse r ? r.getStatusCode().value()
        : e instanceof org.springframework.http.converter.HttpMessageNotReadableException ? 400 : 500;
    String msg = code == 500 ? "internal error" : String.valueOf(e.getMessage());
    return ResponseEntity.status(code).contentType(MediaType.APPLICATION_JSON).body(Map.of("error", Map.of("code", code, "message", msg)));
  }
}
