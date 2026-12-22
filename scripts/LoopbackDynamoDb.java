import java.lang.reflect.Array;

public class LoopbackDynamoDb {
  public static void main(String[] args) throws Exception {
    Class<?> runner;
    try {
      runner = Class.forName("software.amazon.dynamodb.services.local.main.ServerRunner");
    } catch (ClassNotFoundException missing) {
      runner = Class.forName("com.amazonaws.services.dynamodbv2.local.main.ServerRunner");
    }
    Object proxy = runner.getMethod("createServerFromCommandLineArgs", String[].class)
        .invoke(null, (Object) new String[] {"-inMemory", "-sharedDb", "-disableTelemetry", "-port", args[0]});
    var serverField = proxy.getClass().getDeclaredField("server");
    serverField.setAccessible(true);
    Object server = serverField.get(proxy);
    Object connectors = server.getClass().getMethod("getConnectors").invoke(server);
    if (Array.getLength(connectors) == 0) throw new IllegalStateException("No DynamoDB listener");
    for (int i = 0; i < Array.getLength(connectors); i++) {
      Object connector = Array.get(connectors, i);
      connector.getClass().getMethod("setHost", String.class).invoke(connector, "127.0.0.1");
    }
    proxy.getClass().getMethod("start").invoke(proxy);
    proxy.getClass().getMethod("join").invoke(proxy);
  }
}
