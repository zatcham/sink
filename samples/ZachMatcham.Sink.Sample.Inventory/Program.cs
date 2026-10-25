using ZachMatcham.Sink.Sample.Shared;

await using var client = new SampleClient(args.Length > 0 ? args[0] : "inventory-replica");
await client.Replica.InitialiseAsync();

if (args.Contains("--add"))
    await client.AddAsync("Inventory", new InventoryItem("Offline stock item", 1));

if (args.Contains("--quote"))
    await client.AddAsync("Quote", new Quote("Example customer", 12.50m, 2, Guid.CreateVersion7()));

if (!args.Contains("--offline"))
    Console.WriteLine(await client.Engine.SyncAsync());

foreach (var row in await client.ReadAsync())
    Console.WriteLine(row);