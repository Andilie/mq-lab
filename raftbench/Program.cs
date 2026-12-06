string cmd = args.Length > 0 ? args[0].ToLowerInvariant() : "kommander";
int frame = args.Length > 1 && int.TryParse(args[1], out var f) ? f : 512 * 1024;

switch (cmd)
{
    case "kommander":
        await KommanderBench.RunAsync(frame);
        break;
    case "reflect":
        Reflect.Run();
        break;
    default:
        Console.WriteLine("usage: <kommander|reflect> [frameBytes]");
        return 1;
}

return 0;
