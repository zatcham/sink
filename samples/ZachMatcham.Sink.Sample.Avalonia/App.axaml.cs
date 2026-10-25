using Avalonia;
using Avalonia.Controls;
using Avalonia.Controls.ApplicationLifetimes;
using Avalonia.Layout;
using Avalonia.Media;
using Avalonia.Themes.Fluent;
using Avalonia.Threading;
using ZachMatcham.Sink.Hosting;
using ZachMatcham.Sink.Sample.Shared;

namespace ZachMatcham.Sink.Sample.Avalonia;

public sealed class App : Application
{
    public override void Initialize()
    {
        Styles.Add(new FluentTheme());
    }

    public override void OnFrameworkInitializationCompleted()
    {
        if (ApplicationLifetime is IClassicDesktopStyleApplicationLifetime desktop)
            desktop.MainWindow = new ReplicaWindow();
        base.OnFrameworkInitializationCompleted();
    }
}

public sealed class ReplicaWindow : Window
{
    private readonly Button add = new() { Content = "Add offline inventory item", IsEnabled = false };
    private readonly ListBox records = new();
    private readonly TextBlock status = new() { Text = "Preparing local replica…", TextWrapping = TextWrapping.Wrap };
    private readonly SinkTriggerQueue triggers = new();
    private SinkBackgroundService? background;
    private SampleClient? client;

    public ReplicaWindow()
    {
        Title = "Sink — offline inventory and quotes";
        Width = 760;
        Height = 480;
        var sync = new Button { Content = "Synchronise" };
        var quote = new Button { Content = "Add quote at £12.50" };
        var actions = new StackPanel
        { Orientation = Orientation.Horizontal, Spacing = 12, Children = { add, quote, sync } };
        var panel = new DockPanel { Margin = new Thickness(20) };
        DockPanel.SetDock(status, Dock.Top);
        DockPanel.SetDock(actions, Dock.Bottom);
        panel.Children.Add(status);
        panel.Children.Add(actions);
        panel.Children.Add(records);
        Content = panel;
        Opened += async (_, _) => await Start();
        sync.Click += (_, _) => triggers.RequestSync();
        add.Click += async (_, _) => await Add(false);
        quote.Click += async (_, _) => await Add(true);
        Closed += async (_, _) =>
        {
            if (background is not null)
            {
                await background.StopAsync(CancellationToken.None);
                background.Dispose();
            }

            if (client is not null) await client.DisposeAsync();
        };
    }

    private async Task Start()
    {
        try
        {
            client = new SampleClient(Environment.GetEnvironmentVariable("SINK_REPLICA") ?? "desktop-replica");
            await client.Replica.InitialiseAsync();
            await Refresh();
            add.IsEnabled = true;
            client.Engine.StatusChanged += state => Dispatcher.UIThread.Post(async () =>
            {
                status.Text = state.Error is null
                    ? state.Result is { Conflicts: > 0 } result ? $"{result.Conflicts} draft(s) need resolution. Local work is preserved." : state.Phase
                    : $"Offline or sync failed ({state.Error}). Local edits remain available.";
                try { await Refresh(); }
                catch (Exception ex) { status.Text = ex.Message; }
            });
            background = new SinkBackgroundService(client.Engine, triggers);
            await background.StartAsync(CancellationToken.None);
        }
        catch (Exception ex)
        {
            status.Text = ex.Message;
        }
    }

    private async Task Add(bool quote)
    {
        if (client is null) return;
        try
        {
            if (quote) await client.AddAsync("Quote", new Quote("Example customer", 12.50m, 1, Guid.CreateVersion7()));
            else await client.AddAsync("Inventory", new InventoryItem("Local stock item", 1));
            await Refresh();
            triggers.RequestSync();
        }
        catch (Exception ex)
        {
            status.Text = ex.Message;
        }
    }

    private async Task Refresh()
    {
        if (client is not null) records.ItemsSource = await client.ReadAsync();
    }
}