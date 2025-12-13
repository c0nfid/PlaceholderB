package alice.placeholderdb;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import me.clip.placeholderapi.PlaceholderAPI;
import org.bukkit.Bukkit;
import org.bukkit.OfflinePlayer;
import org.bukkit.entity.Player;
import org.bukkit.command.*;
import org.bukkit.plugin.java.JavaPlugin;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.regex.Pattern;

public final class PlaceholderDBPlugin extends JavaPlugin implements TabExecutor {

    private static final Pattern SAFE_NAME = Pattern.compile("^[A-Za-z0-9_]+$");

    private HikariDataSource dsWrite;
    private HikariDataSource dsRead;

    private List<String> placeholders = List.of();
    private String targetTable;
    private boolean createTargetTableIfMissing;

    private boolean pollEnabled;
    private long pollPeriodTicks;
    private int pollTaskId = -1;

    private String playersMode; // CONFIG | DB
    private List<String> playersList = List.of();
    private String playersDbTable;
    private String playersDbColumn;
    private String playersDbWhere;

    // REST
    private HttpServer restServer;
    private ExecutorService restExecutor;
    private boolean restEnabled;
    private String restBind;
    private int restPort;
    private String restToken;
    private String restFormat; // json | text
    private int restTimeoutMillis;
    private boolean restWriteToDb;

    @Override
    public void onEnable() {
        saveDefaultConfig();

        if (!Bukkit.getPluginManager().isPluginEnabled("PlaceholderAPI")) {
            getLogger().severe("PlaceholderAPI не найден. Плагин отключён.");
            Bukkit.getPluginManager().disablePlugin(this);
            return;
        }

        loadFromConfig();
        initDataSources();

        if (createTargetTableIfMissing) createTargetTable();

        PluginCommand cmd = getCommand("phdb");
        if (cmd != null) {
            cmd.setExecutor(this);
            cmd.setTabCompleter(this);
        }

        startPollingTask();
        if (restEnabled) startRestServer();

        getLogger().info("PlaceholderDB включён.");
    }

    @Override
    public void onDisable() {
        stopRestServer();
        stopPollingTask();
        if (dsRead != null) dsRead.close();
        if (dsWrite != null) dsWrite.close();
    }

    private void loadFromConfig() {
        reloadConfig();

        placeholders = getConfig().getStringList("placeholders");

        targetTable = getConfig().getString("targetTable", "PlaceholdersB");
        assertSafe("targetTable", targetTable);

        createTargetTableIfMissing = getConfig().getBoolean("createTargetTableIfMissing", true);

        pollEnabled = getConfig().getBoolean("poll.enabled", true);
        long seconds = getConfig().getLong("poll.periodSeconds", 60);
        pollPeriodTicks = Math.max(20L, seconds * 20L);

        playersMode = getConfig().getString("players.mode", "CONFIG").trim().toUpperCase(Locale.ROOT);
        playersList = getConfig().getStringList("players.list");

        playersDbTable = getConfig().getString("players.db.table", "Users");
        playersDbColumn = getConfig().getString("players.db.column", "playername");
        playersDbWhere = getConfig().getString("players.db.where", "1=1");

        assertSafe("players.db.table", playersDbTable);
        assertSafe("players.db.column", playersDbColumn);

        restEnabled = getConfig().getBoolean("rest.enabled", false);
        restBind = getConfig().getString("rest.bind", "127.0.0.1");
        restPort = getConfig().getInt("rest.port", 8080);
        restToken = getConfig().getString("rest.token", "");
        restFormat = getConfig().getString("rest.format", "json").trim().toLowerCase(Locale.ROOT);
        if (!restFormat.equals("json") && !restFormat.equals("text")) restFormat = "json";
        restTimeoutMillis = Math.max(100, getConfig().getInt("rest.timeoutMillis", 2000));
        restWriteToDb = getConfig().getBoolean("rest.writeToDb", false);
    }

    private void assertSafe(String key, String value) {
        if (value == null || !SAFE_NAME.matcher(value).matches()) {
            throw new IllegalArgumentException("Небезопасное значение в конфиге: " + key + "=" + value);
        }
    }

    private HikariDataSource makeDS(String prefix) {
        String host = getConfig().getString(prefix + ".host");
        int port = getConfig().getInt(prefix + ".port", 3306);
        String db = getConfig().getString(prefix + ".name");
        String user = getConfig().getString(prefix + ".user");
        String pass = getConfig().getString(prefix + ".password");
        String params = getConfig().getString(prefix + ".params", "useSSL=false");

        if (db == null || db.isBlank()) throw new IllegalArgumentException(prefix + ".name пустой");
        if (!SAFE_NAME.matcher(db).matches()) throw new IllegalArgumentException("Небезопасное имя базы: " + db);

        String jdbcUrl = "jdbc:mariadb://" + host + ":" + port + "/" + db + "?" + params;

        try {
            Class.forName("org.mariadb.jdbc.Driver");
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException("MariaDB JDBC driver not found in plugin jar", e);
        }

        HikariConfig hc = new HikariConfig();
        hc.setDriverClassName("org.mariadb.jdbc.Driver");
        hc.setJdbcUrl(jdbcUrl);
        hc.setUsername(user);
        hc.setPassword(pass);

        hc.setMaximumPoolSize(10);
        hc.setMinimumIdle(2);
        hc.setConnectionTimeout(10_000);
        hc.setPoolName("PlaceholderDB-" + prefix);

        return new HikariDataSource(hc);
    }

    private void initDataSources() {
        boolean createDb = getConfig().getBoolean("database.write.createDatabaseIfMissing", false);
        String writeDb = getConfig().getString("database.write.name", "PlaceholderDB");

        if (createDb && writeDb != null && SAFE_NAME.matcher(writeDb).matches()) {
            String host = getConfig().getString("database.write.host");
            int port = getConfig().getInt("database.write.port", 3306);
            String user = getConfig().getString("database.write.user");
            String pass = getConfig().getString("database.write.password");
            String params = getConfig().getString("database.write.params", "useSSL=false");
            String adminUrl = "jdbc:mariadb://" + host + ":" + port + "/?" + params;

            try (Connection c = DriverManager.getConnection(adminUrl, user, pass);
                 Statement st = c.createStatement()) {
                st.execute("CREATE DATABASE IF NOT EXISTS `" + writeDb + "` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci");
            } catch (SQLException e) {
                getLogger().warning("Не удалось создать базу " + writeDb + " (если нет прав — ок): " + e.getMessage());
            }
        }

        dsWrite = makeDS("database.write");
        dsRead = makeDS("database.read");
    }

    private void createTargetTable() {
        String sql = """
            CREATE TABLE IF NOT EXISTS %s (
              playername  VARCHAR(120) NOT NULL,
              placeholder VARCHAR(255) NOT NULL,
              value       TEXT NULL,
              PRIMARY KEY (playername, placeholder)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
            """.formatted(targetTable);

        try (Connection c = dsWrite.getConnection(); Statement st = c.createStatement()) {
            st.execute(sql);
        } catch (SQLException e) {
            getLogger().severe("Не удалось создать таблицу " + targetTable + " в WRITE-БД: " + e.getMessage());
        }
    }

    // ---------------- Polling ----------------

    private void startPollingTask() {
        stopPollingTask();
        if (!pollEnabled) return;

        pollTaskId = Bukkit.getScheduler().scheduleSyncRepeatingTask(
                this, this::pollAllConfigured, 20L, pollPeriodTicks
        );
    }

    private void stopPollingTask() {
        if (pollTaskId != -1) {
            Bukkit.getScheduler().cancelTask(pollTaskId);
            pollTaskId = -1;
        }
    }

    private void pollAllConfigured() {
        if (placeholders.isEmpty()) return;

        if ("DB".equals(playersMode)) {
            Bukkit.getScheduler().runTaskAsynchronously(this, () -> {
                List<String> names = fetchPlayernamesFromReadDb();
                Bukkit.getScheduler().runTask(this, () -> names.forEach(this::pollOnePlayer));
            });
        } else {
            playersList.forEach(this::pollOnePlayer);
        }
    }

    private List<String> fetchPlayernamesFromReadDb() {
        String sql = "SELECT " + playersDbColumn + " FROM " + playersDbTable + " WHERE " + playersDbWhere;
        List<String> out = new ArrayList<>();

        try (Connection c = dsRead.getConnection();
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery(sql)) {

            while (rs.next()) {
                String name = rs.getString(1);
                if (name != null && !name.isBlank()) out.add(name.trim());
            }
        } catch (SQLException e) {
            getLogger().warning("Ошибка чтения playername из READ-БД (" + playersDbTable + "): " + e.getMessage());
        }
        return out;
    }

    private void pollOnePlayer(String playerName) {
        if (playerName == null || playerName.isBlank()) return;

        OfflinePlayer off = Bukkit.getOfflinePlayer(playerName);

        Map<String, String> values = new LinkedHashMap<>();
        for (String ph : placeholders) {
            String v = PlaceholderAPI.setPlaceholders(off, ph);
            values.put(ph, v);
        }

        Bukkit.getScheduler().runTaskAsynchronously(this, () -> upsertValues(playerName, values));
    }

    private void upsertValues(String playerName, Map<String, String> values) {
        if (values.isEmpty()) return;

        String sql = """
            INSERT INTO %s (playername, placeholder, value)
            VALUES (?, ?, ?)
            ON DUPLICATE KEY UPDATE
              value = IF(value <=> VALUES(value), value, VALUES(value))
            """.formatted(targetTable);

        try (Connection c = dsWrite.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {

            for (var e : values.entrySet()) {
                ps.setString(1, playerName);
                ps.setString(2, e.getKey());
                ps.setString(3, e.getValue());
                ps.addBatch();
            }
            ps.executeBatch();
        } catch (SQLException e) {
            getLogger().warning("Ошибка записи в WRITE-БД (" + targetTable + "): " + e.getMessage());
        }
    }

    // ---------------- REST LIVE PARSE ----------------

    private void startRestServer() {
        try {
            InetSocketAddress addr = new InetSocketAddress(restBind, restPort);
            restServer = HttpServer.create(addr, 0);

            restExecutor = Executors.newFixedThreadPool(4);
            restServer.setExecutor(restExecutor);

            // /parse?player=NAME&placeholder=ph
            restServer.createContext("/parse", this::handleParseQuery);
            // /player/placeholder
            restServer.createContext("/", this::handleLivePath);

            restServer.start();
            getLogger().info("REST запущен на http://" + restBind + ":" + restPort);
        } catch (Exception e) {
            getLogger().severe("Не удалось запустить REST: " + e.getMessage());
        }
    }

    private void stopRestServer() {
        if (restServer != null) {
            restServer.stop(0);
            restServer = null;
        }
        if (restExecutor != null) {
            restExecutor.shutdownNow();
            restExecutor = null;
        }
    }

    private void handleParseQuery(HttpExchange ex) throws IOException {
        if (!"GET".equalsIgnoreCase(ex.getRequestMethod())) {
            sendText(ex, 405, "Method Not Allowed");
            return;
        }

        Map<String, String> q = parseQuery(ex.getRequestURI().getRawQuery());
        if (!checkToken(ex, q)) {
            sendText(ex, 401, "Unauthorized");
            return;
        }

        String player = q.getOrDefault("player", "").trim();
        String ph = q.getOrDefault("placeholder", "").trim();

        if (player.isBlank() || ph.isBlank()) {
            sendText(ex, 400, "Missing player or placeholder");
            return;
        }

        ph = normalizePlaceholder(ph);
        if (ph.length() > 512) {
            sendText(ex, 400, "Placeholder too long");
            return;
        }

        respondWithLiveParsedValue(ex, player, ph);
    }

    private void handleLivePath(HttpExchange ex) throws IOException {
        if (!"GET".equalsIgnoreCase(ex.getRequestMethod())) {
            sendText(ex, 405, "Method Not Allowed");
            return;
        }

        Map<String, String> q = parseQuery(ex.getRequestURI().getRawQuery());
        if (!checkToken(ex, q)) {
            sendText(ex, 401, "Unauthorized");
            return;
        }

        String rawPath = ex.getRequestURI().getRawPath();
        if (rawPath == null || rawPath.equals("/") || rawPath.equalsIgnoreCase("/parse")) {
            sendText(ex, 200, "OK");
            return;
        }

        String[] parts = rawPath.split("/");
        if (parts.length < 3) {
            sendText(ex, 400, "Use /player/placeholder or /parse?player=...&placeholder=...");
            return;
        }

        String player = urlDecode(parts[1]).trim();
        String ph = urlDecode(parts[2]).trim();

        if (player.isBlank() || ph.isBlank()) {
            sendText(ex, 400, "Missing player or placeholder");
            return;
        }

        ph = normalizePlaceholder(ph);
        if (ph.length() > 512) {
            sendText(ex, 400, "Placeholder too long");
            return;
        }

        respondWithLiveParsedValue(ex, player, ph);
    }

    private void respondWithLiveParsedValue(HttpExchange ex, String playerName, String placeholder) throws IOException {
        String value;
        try {
            value = parsePlaceholderOnMainThread(playerName, placeholder);
        } catch (TimeoutException te) {
            if (restFormat.equals("json")) sendJson(ex, 504, "{\"ok\":false,\"error\":\"timeout\"}");
            else sendText(ex, 504, "");
            return;
        } catch (Exception e) {
            String msg = e.getClass().getSimpleName() + ": " + (e.getMessage() == null ? "" : e.getMessage());
            if (restFormat.equals("json")) sendJson(ex, 500, "{\"ok\":false,\"error\":" + json(msg) + "}");
            else sendText(ex, 500, msg);
            return;
        }

        if (restWriteToDb) {
            Map<String, String> m = new LinkedHashMap<>();
            m.put(placeholder, value);
            Bukkit.getScheduler().runTaskAsynchronously(this, () -> upsertValues(playerName, m));
        }

        if (restFormat.equals("json")) {
            sendJson(ex, 200,
                    "{\"ok\":true,\"player\":" + json(playerName) +
                            ",\"placeholder\":" + json(placeholder) +
                            ",\"value\":" + json(value) + "}");
        } else {
            sendText(ex, 200, value == null ? "" : value);
        }
    }

    private String parsePlaceholderOnMainThread(String playerName, String placeholder)
            throws ExecutionException, InterruptedException, TimeoutException {

        Future<String> f = Bukkit.getScheduler().callSyncMethod(this, () -> {
            Player online = Bukkit.getPlayerExact(playerName);
            if (online != null) {
                return PlaceholderAPI.setPlaceholders(online, placeholder);
            }
            OfflinePlayer off = Bukkit.getOfflinePlayer(playerName);
            return PlaceholderAPI.setPlaceholders(off, placeholder);
        });

        return f.get(restTimeoutMillis, TimeUnit.MILLISECONDS);
    }

    // ---------------- REST helpers ----------------

    private boolean checkToken(HttpExchange ex, Map<String, String> query) {
        if (restToken == null || restToken.isBlank()) return true;

        String header = ex.getRequestHeaders().getFirst("X-API-Key");
        if (header != null && header.equals(restToken)) return true;

        String qt = query.get("token");
        return qt != null && qt.equals(restToken);
    }

    private static Map<String, String> parseQuery(String rawQuery) {
        Map<String, String> m = new HashMap<>();
        if (rawQuery == null || rawQuery.isBlank()) return m;
        for (String pair : rawQuery.split("&")) {
            int idx = pair.indexOf('=');
            if (idx <= 0) continue;
            String k = urlDecode(pair.substring(0, idx));
            String v = urlDecode(pair.substring(idx + 1));
            m.put(k, v);
        }
        return m;
    }

    private static String urlDecode(String s) {
        try {
            return URLDecoder.decode(s, StandardCharsets.UTF_8);
        } catch (Exception e) {
            return s;
        }
    }

    // "vault_eco_balance"/"%vault_eco_balance%"
    private static String normalizePlaceholder(String ph) {
        ph = ph.trim();
        if (ph.isEmpty()) return ph;
        boolean starts = ph.startsWith("%");
        boolean ends = ph.endsWith("%");
        if (!starts) ph = "%" + ph;
        if (!ends) ph = ph + "%";
        return ph;
    }

    private static void sendText(HttpExchange ex, int code, String body) throws IOException {
        byte[] bytes = (body == null ? "" : body).getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
        ex.sendResponseHeaders(code, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static void sendJson(HttpExchange ex, int code, String json) throws IOException {
        byte[] bytes = (json == null ? "" : json).getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        ex.sendResponseHeaders(code, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static String json(String s) {
        if (s == null) return "null";
        String esc = s
                .replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\n", "\\n")
                .replace("\r", "\\r")
                .replace("\t", "\\t");
        return "\"" + esc + "\"";
    }

    // ---------------- Commands ----------------

    @Override
    public boolean onCommand(CommandSender sender, Command cmd, String label, String[] args) {
        if (args.length == 0) return false;

        switch (args[0].toLowerCase(Locale.ROOT)) {
            case "reload" -> {
                loadFromConfig();
                startPollingTask();

                stopRestServer();
                if (restEnabled) startRestServer();

                sender.sendMessage("PlaceholderDB: config перезагружен.");
                return true;
            }
            case "poll" -> {
                if (args.length < 2) return false;
                String nick = args[1];
                Bukkit.getScheduler().runTask(this, () -> pollOnePlayer(nick));
                sender.sendMessage("PlaceholderDB: опрос запущен для " + nick);
                return true;
            }

            case "pollall" -> {
                Bukkit.getScheduler().runTask(this, this::pollAllConfigured);
                sender.sendMessage("PlaceholderDB: опрос запущен для всех.");
                return true;
            }
            default -> {
                return false;
            }
        }
    }

    @Override
    public List<String> onTabComplete(CommandSender sender, Command cmd, String alias, String[] args) {
        if (args.length == 1) return List.of("poll", "pollall", "reload");
        return List.of();
    }
}
