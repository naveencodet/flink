/** FLINK-40789 tracking (fork only): prints whether Flink's shaded Netty can load native OpenSSL. */
public class OpenSslCheck {
    public static void main(String[] args) throws Exception {
        Class<?> c = Class.forName("org.apache.flink.shaded.netty4.io.netty.handler.ssl.OpenSsl");
        boolean available = (Boolean) c.getMethod("isAvailable").invoke(null);
        System.out.println("OpenSsl.isAvailable() = " + available);
        if (available) {
            System.out.println("OpenSsl.versionString() = " + c.getMethod("versionString").invoke(null));
        }
        Throwable t = (Throwable) c.getMethod("unavailabilityCause").invoke(null);
        while (t != null) {
            System.out.println("  cause: " + t);
            t = t.getCause();
        }
    }
}
