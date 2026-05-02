using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using System.Text.Json;

// ── Base de datos ─────────────────────────────────────────
var db = new AppDbContext();
await db.Database.EnsureCreatedAsync();

// ── Menú simple ───────────────────────────────────────────
Console.WriteLine("=== Kafka Logger ===");
Console.WriteLine("1. Producir log");
Console.WriteLine("2. Consumir logs (guarda en SQLite)");
Console.Write("Elige: ");
var opcion = Console.ReadLine();

if (opcion == "1")
{
    var config = new ProducerConfig { BootstrapServers = "192.168.58.171:9092" };
    using var producer = new ProducerBuilder<Null, string>(config).Build();

    Console.Write("Mensaje a enviar: ");
    var mensaje = Console.ReadLine() ?? "sin mensaje";

    var log = new LogMessage { Mensaje = mensaje, Nivel = "INFO", Servicio = "KafkaLogger" };
    var json = JsonSerializer.Serialize(log);

    await producer.ProduceAsync("app.logs", new Message<Null, string> { Value = json });
    Console.WriteLine("✅ Log enviado a Kafka.");
}
else if (opcion == "2")
{
    var config = new ConsumerConfig
    {
        BootstrapServers = "192.168.58.171:9092",
        GroupId = "logger-group",
        AutoOffsetReset = AutoOffsetReset.Earliest
    };

    using var consumer = new ConsumerBuilder<Ignore, string>(config).Build();
    consumer.Subscribe("app.logs");

    Console.WriteLine("Escuchando... (Ctrl+C para salir)");
    while (true)
    {
        var result = consumer.Consume();
        var log = JsonSerializer.Deserialize<LogMessage>(result.Message.Value);
        if (log is null) continue;

        log.FechaRecibido = DateTime.UtcNow;
        db.Logs.Add(log);
        await db.SaveChangesAsync();

        Console.WriteLine($"💾 Guardado: [{log.Nivel}] {log.Servicio} - {log.Mensaje}");
    }
}

// ── Modelos ───────────────────────────────────────────────
public class LogMessage
{
    public int Id { get; set; }
    public string Nivel { get; set; } = "INFO";
    public string Servicio { get; set; } = "";
    public string Mensaje { get; set; } = "";
    public DateTime FechaRecibido { get; set; } = DateTime.UtcNow;
}

public class AppDbContext : DbContext
{
    public DbSet<LogMessage> Logs => Set<LogMessage>();

    protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
        => optionsBuilder.UseSqlite("Data Source=logs.db");
}