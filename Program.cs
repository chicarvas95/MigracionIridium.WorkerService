using Inmosat.MigracionIridium.WorkerService.Models.SMTP;
using Inmosat.MigracionIridium.WorkerService.Repositories;
using Inmosat.MigracionIridium.WorkerService.Repositories.Interfaces;
using Inmosat.MigracionIridium.WorkerService.Services.ServiceLayerPattern;
using Inmosat.MigracionIridium.WorkerService.Services.Email;
using Inmosat.MigracionIridium.WorkerService.Workers;
using Inmosat.MigracionIridium.WorkerService.Services.LogicWorkers;
using Inmosat.MigracionIridium.WorkerService.Services.LogicWorkers.Interfaces;
using Inmosat.MigracionIridium.WorkerService.Services.ServiceLayerPattern.Interfaces;
using Serilog;
using Inmosat.MigracionIridium.WorkerService.Models.RabbitMQ;

//var builder = Host.CreateApplicationBuilder(args);
Log.Logger = new LoggerConfiguration()
    .Enrich.FromLogContext()
    .WriteTo.Console()
    .WriteTo.File(
                    @"C:\LogsListenerIridium\ListenerIridiumService.txt",
                    rollingInterval: RollingInterval.Day,
                    retainedFileCountLimit: 7,
                    fileSizeLimitBytes: 10_000_000,
                    rollOnFileSizeLimit: true,
                    shared: true
                 )
    .CreateLogger();

//CARGAR CONFIGURACION SMTP DESDE EL ARCHIVO "appsettings.json"

//builder.Services.Configure<SMTPSettings>(builder.Configuration.GetSection("SMTPCredentials"));
//Host.CreateDefaultBuilder(args)
//    .ConfigureAppConfiguration((hostingContext, config ) => 
//      {
//          config.AddJsonFile("appsettings.json", optional: false, reloadOnChange: true);
//      })
//      .ConfigureServices(( hostContext,services) =>
//      {
//          services.Configure<RabbitMQSettings>(hostContext.Configuration.GetSection("RabbitMQCredentials"));
//          services.Configure<SMTPSettings>(hostContext.Configuration.GetSection("SMTPCredentials"));
//         //REGISTRO DE CAPAS DEL PATRON REPOSITORY + SERVICE LAYER
//          services.AddSingleton<ICajaService, CajaService>();
//          services.AddSingleton<ILogicTcpListenerIridium, LogicTcpListenerIridium>();
//          //services.AddSingleton<ILogicTcpListenerIridium, LogicTcpListenerIridium>();
//          services.AddSingleton<ICajaRepository, CajaRepository>();
//          //REGISTRO SERVICIO DE CORREO MAILKIT
//          builder.Services.AddSingleton<EmailService>();
//          //builder.Services.AddSingleton<Report>();
//          services.AddHostedService<TcpListenerIridium>();
//          services.AddSingleton<IConfiguration>(hostContext.Configuration);
//      })
//      .Build()
//      .Run();

var host = Host.CreateDefaultBuilder(args)
    .UseWindowsService(options =>
    {
        options.ServiceName = "IridiumService";
    })
    .ConfigureAppConfiguration((hostingContext, config) =>
    {
        config.AddJsonFile("appsettings.json", optional: true, reloadOnChange: true);
    })
    .ConfigureServices((hostContext, services) =>
    {
        services.AddHostedService<TcpListenerIridium>(); // Tu clase Worker
        services.Configure<RabbitMQSettings>(hostContext.Configuration.GetSection("RabbitMQCredentials"));
        services.Configure<SMTPSettings>(hostContext.Configuration.GetSection("SMTPCredentials"));
        services.AddSingleton<ICajaService, CajaService>();
        services.AddSingleton<ICajaRepository, CajaRepository>();
        services.AddSingleton<IRepositoryVoyager, RepositoryVoyager>();
        services.AddSingleton<ILogicTcpListenerIridium, LogicTcpListenerIridium>();
        services.AddSingleton<EmailService>();
        services.AddSingleton<IConfiguration>(hostContext.Configuration);
    })
    .ConfigureLogging(logging =>
    {
        logging.ClearProviders();
        logging.AddSerilog();
        logging.AddConsole(); // o Serilog, si usas Serilog
    })
    .Build();

await host.RunAsync();
//var host = builder.Build();
//host.Run();
