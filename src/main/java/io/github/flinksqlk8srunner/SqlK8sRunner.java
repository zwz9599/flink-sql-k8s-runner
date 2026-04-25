package io.github.flinksqlk8srunner;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.StatementSet;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Flink SQL K8s Runner - Executes SQL files as Flink jobs on Kubernetes.
 * Designed for use with flink-k8s-operator application mode (FlinkDeployment).
 */
public class SqlK8sRunner {

    private static final Pattern SET_PATTERN = Pattern.compile(
            "^SET\\s+(['\"]?)([^'\"=\\s]+)\\1\\s*=\\s*(['\"]?)(.*?)\\3$", Pattern.CASE_INSENSITIVE);
    private static final Pattern SET_KEY_ONLY = Pattern.compile(
            "^SET\\s+(['\"]?)([^'\"=\\s]+)\\1$", Pattern.CASE_INSENSITIVE);
    private static final Pattern RESET_PATTERN = Pattern.compile(
            "^RESET\\s+(['\"]?)([^'\"=\\s]+)\\1$", Pattern.CASE_INSENSITIVE);

    private static TableEnvironment tEnv;
    private static Configuration sqlConfig;

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.err.println("Usage: SqlK8sRunner <sql-file-path>");
            System.exit(1);
        }

        String sqlFilePath = args[0];
        if (sqlFilePath.startsWith("local://")) {
            sqlFilePath = sqlFilePath.substring("local://".length());
        }
        System.out.println("Reading SQL from: " + sqlFilePath);

        String sqlContent = new String(Files.readAllBytes(Paths.get(sqlFilePath)));

        EnvironmentSettings settings = EnvironmentSettings.inStreamingMode();
        tEnv = TableEnvironment.create(settings);
        sqlConfig = tEnv.getConfig().getConfiguration();

        List<String> statements = splitSql(sqlContent);

        StatementSet statementSet = null;

        for (int i = 0; i < statements.size(); i++) {
            String stmt = statements.get(i);
            System.out.println("Executing statement [" + (i + 1) + "/" + statements.size() + "]: " + stmt);

            String upperStmt = stmt.toUpperCase().trim();

            if (upperStmt.startsWith("SET ")) {
                handleSet(stmt);
                continue;
            }
            if (upperStmt.startsWith("RESET ")) {
                handleReset(stmt);
                continue;
            }
            if (upperStmt.startsWith("BEGIN STATEMENT SET")) {
                statementSet = tEnv.createStatementSet();
                continue;
            }
            if (upperStmt.startsWith("END")) {
                if (statementSet != null) {
                    TableResult result = statementSet.execute();
                    result.await();
                    statementSet = null;
                }
                continue;
            }

            if (statementSet != null && upperStmt.startsWith("INSERT")) {
                statementSet.addInsertSql(stmt);
                continue;
            }

            TableResult result = tEnv.executeSql(stmt);
            if (upperStmt.startsWith("INSERT")) {
                result.await();
            }
        }

        System.out.println("All statements executed successfully.");
    }

    private static void handleSet(String stmt) {
        Matcher matcher = SET_PATTERN.matcher(stmt.trim());
        if (matcher.matches()) {
            String key = matcher.group(2);
            String value = matcher.group(4);
            sqlConfig.setString(key, value);
            System.out.println("Config set: " + key + "=" + value);
            return;
        }
        matcher = SET_KEY_ONLY.matcher(stmt.trim());
        if (matcher.matches()) {
            String key = matcher.group(2);
            System.out.println("Config: " + key + "=" + sqlConfig.getString(key, ""));
            return;
        }
        System.err.println("Unrecognized SET statement: " + stmt);
    }

    private static void handleReset(String stmt) {
        Matcher matcher = RESET_PATTERN.matcher(stmt.trim());
        if (matcher.matches()) {
            String key = matcher.group(2);
            ConfigOption<String> option =
                    ConfigOptions.key(key).stringType().noDefaultValue();
            sqlConfig.removeConfig(option);
            System.out.println("Config reset: " + key);
            return;
        }
        System.err.println("Unrecognized RESET statement: " + stmt);
    }

    private static List<String> splitSql(String sql) {
        List<String> statements = new ArrayList<>();
        StringBuilder current = new StringBuilder();

        for (String line : sql.split("\n")) {
            String trimmed = line.trim();
            if (trimmed.isEmpty() || trimmed.startsWith("--")) {
                continue;
            }

            current.append(line).append("\n");

            if (trimmed.endsWith(";")) {
                String s = current.toString().trim();
                s = s.substring(0, s.length() - 1).trim();
                if (!s.isEmpty()) {
                    statements.add(s);
                }
                current = new StringBuilder();
            }
        }

        String remaining = current.toString().trim();
        if (!remaining.isEmpty()) {
            if (remaining.endsWith(";")) {
                remaining = remaining.substring(0, remaining.length() - 1).trim();
            }
            if (!remaining.isEmpty()) {
                statements.add(remaining);
            }
        }

        return statements;
    }
}