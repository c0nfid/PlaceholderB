package alice.placeholderdb;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import me.clip.placeholderapi.PlaceholderAPI;
import org.bukkit.Bukkit;
import org.bukkit.OfflinePlayer;
import org.bukkit.command.*;
import org.bukkit.plugin.java.JavaPlugin;

import java.sql.*;
import java.util.*;
import java.util.regex.Pattern;

public final class PlaceholderDBPlugin extends JavaPlugin implements TabExecutor {

    private static final Pattern SAFE_NAME = Pattern.compile("^[A-Za-z0-9_]+$");

    private HikariDataSource dsWrite; // пишет в PlaceholderDB (или куда настроишь)
    private HikariDataSource dsRead;  // читает playername из другой базы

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

        if (createTargetTableIfMissing) {
            createTargetTable();
        }

        PluginCommand cmd = getCommand("phdb");
        if (cmd != null) {
            cmd.setExecutor(this);
            cmd.setTabCompleter(this);
        }

        startPollingTask();
        getLogger().info("PlaceholderDB включён.");
    }

    @Override
    public void onDisable() {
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

        HikariConfig hc = new HikariConfig();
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
        String writeDb = getConfig().getString("database.write.name", "PlaceholderDB");
        if (writeDb == null || writeDb.isBlank()) writeDb = "PlaceholderDB";
        if (!SAFE_NAME.matcher(writeDb).matches()) throw new IllegalArgumentException("Небезопасное имя write базы: " + writeDb);

        boolean createDb = getConfig().getBoolean("database.write.createDatabaseIfMissing", false);
        if (createDb) {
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
        dsRead  = makeDS("database.read");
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

    private void startPollingTask() {
        stopPollingTask();
        if (!pollEnabled) return;

        pollTaskId = Bukkit.getScheduler().scheduleSyncRepeatingTask(
                this,
                this::pollAllConfigured,
                20L,
                pollPeriodTicks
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
            // 1) async читаем ники
            Bukkit.getScheduler().runTaskAsynchronously(this, () -> {
                List<String> names = fetchPlayernamesFromReadDb();
                // 2) sync парсим плейсхолдеры
                Bukkit.getScheduler().runTask(this, () -> names.forEach(this::pollOnePlayer));
            });
        } else {
            // CONFIG mode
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

    // --- Команды ---

    @Override
    public boolean onCommand(CommandSender sender, Command cmd, String label, String[] args) {
        if (args.length == 0) return false;

        switch (args[0].toLowerCase(Locale.ROOT)) {
            case "reload" -> {
                loadFromConfig();
                startPollingTask();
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

