using Pz.Connectors.Abstractions;
using Snowflake.Data.Client;

namespace Pz.Connector.Snowflake;

/// <summary>The connection's credential: which <c>auth:</c> shape it uses, which keys that shape needs,
/// and the driver properties it becomes. A key that belongs to another shape is refused, so one
/// connection never says two things about how it signs in.</summary>
internal static class SfAuth
{
    private const string KeyPair = "key_pair";

    private sealed record Shape(string Authenticator, string[] Required, string[] Optional);

    private static readonly Dictionary<string, Shape> Shapes = new(StringComparer.Ordinal)
    {
        // Exactly one of private_key_path / private_key; checked apart from the table.
        [KeyPair] = new("snowflake_jwt", ["user"], ["private_key_path", "private_key", "private_key_passphrase"]),
        ["access_token"] = new("programmatic_access_token", ["user", "token"], []),
        ["oauth"] = new("oauth", ["token"], ["user"]),
        ["oauth_client_credentials"] = new("oauth_client_credentials",
            ["oauth_client_id", "oauth_client_secret", "oauth_token_url"], ["oauth_scope", "user"]),
    };

    private static readonly string[] CredentialKeys =
        [.. Shapes.Values.SelectMany(s => s.Required.Concat(s.Optional)).Distinct(StringComparer.Ordinal)];

    /// <summary>Every problem with the credential keys, in one pass. Names keys, never values.</summary>
    public static List<string> Validate(ConnectorConfig config)
    {
        var errors = new List<string>();
        var auth = config.GetString("auth") ?? KeyPair;
        if (!Shapes.TryGetValue(auth, out var shape))
        {
            errors.Add($"'auth' must be one of {string.Join(", ", Shapes.Keys)} (got '{auth}')");
            return errors;
        }

        errors.AddRange(shape.Required.Where(k => !IsSet(config, k))
            .Select(k => $"snowflake connection requires '{k}' with auth '{auth}'"));
        errors.AddRange(CredentialKeys
            .Where(k => IsSet(config, k) && !shape.Required.Contains(k) && !shape.Optional.Contains(k))
            .Select(k => $"'{k}' does not apply to auth '{auth}'"));

        if (auth == KeyPair && IsSet(config, "private_key_path") == IsSet(config, "private_key"))
        {
            errors.Add("snowflake connection requires exactly one of 'private_key_path' and 'private_key' with auth 'key_pair'");
        }

        // The driver's own rule; without it the refusal only comes at the first connection.
        if (auth == "oauth_client_credentials" && !IsSet(config, "oauth_scope") && !IsSet(config, "role"))
        {
            errors.Add("snowflake connection requires 'oauth_scope' or 'role' with auth 'oauth_client_credentials'");
        }

        if (config.GetString("oauth_token_url") is { Length: > 0 } url &&
            !(Uri.TryCreate(url, UriKind.Absolute, out var parsed) && parsed.Scheme == Uri.UriSchemeHttps))
        {
            errors.Add("'oauth_token_url' must be an absolute https URL: the client secret is sent to it");
        }

        return errors;
    }

    /// <summary>Writes the credential's driver properties. Call after <see cref="Validate"/> found nothing.</summary>
    public static void Apply(ConnectorConfig config, SnowflakeDbConnectionStringBuilder builder)
    {
        builder["authenticator"] = Shapes[config.GetString("auth") ?? KeyPair].Authenticator;
        if (IsSet(config, "private_key_path"))
        {
            builder["private_key_file"] = SnowflakeConnector.ResolvePrivateKeyPath(config);
        }

        Copy("user", "user");
        Copy("private_key", "private_key");
        Copy("private_key_passphrase", "private_key_pwd");
        Copy("token", "token");
        Copy("oauth_client_id", "oauthclientid");
        Copy("oauth_client_secret", "oauthclientsecret");
        Copy("oauth_token_url", "oauthtokenrequesturl");
        Copy("oauth_scope", "oauthscope");

        void Copy(string option, string property)
        {
            if (config.GetString(option) is { Length: > 0 } value) { builder[property] = value; }
        }
    }

    private static bool IsSet(ConnectorConfig config, string key) => config.GetString(key) is { Length: > 0 };
}
