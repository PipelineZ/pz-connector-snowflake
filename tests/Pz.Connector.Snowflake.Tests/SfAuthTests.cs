using Pz.Connectors.Abstractions;
using Snowflake.Data.Client;

namespace Pz.Connector.Snowflake.Tests;

public class SfAuthTests
{
    private static ConnectorConfig Config(params (string Key, object? Value)[] credential)
    {
        var values = new Dictionary<string, object?>
        {
            ["account"] = "a", ["database"] = "d", ["warehouse"] = "w",
        };
        foreach (var (key, value) in credential) { values[key] = value; }
        return new(values);
    }

    private static SnowflakeDbConnectionStringBuilder Build(ConnectorConfig config) =>
        new() { ConnectionString = SnowflakeConnector.BuildConnectionString(config) };

    [Fact]
    public void Access_token_uses_the_programmatic_access_token_authenticator()
    {
        var cs = Build(Config(("auth", "access_token"), ("user", "u"), ("token", "t;1")));
        Assert.Equal("programmatic_access_token", cs["authenticator"]);
        Assert.Equal("u", cs["user"]);
        Assert.Equal("t;1", cs["token"]);
        Assert.False(cs.ContainsKey("private_key_file"));
    }

    [Fact]
    public void Oauth_passes_the_token_and_needs_no_user()
    {
        var cs = Build(Config(("auth", "oauth"), ("token", "t")));
        Assert.Equal("oauth", cs["authenticator"]);
        Assert.Equal("t", cs["token"]);
        Assert.False(cs.ContainsKey("user"));
    }

    [Fact]
    public void Client_credentials_map_to_the_driver_properties()
    {
        var cs = Build(Config(("auth", "oauth_client_credentials"), ("oauth_client_id", "id"),
            ("oauth_client_secret", "s=;x"), ("oauth_token_url", "https://idp.example/token"), ("oauth_scope", "session:role:R")));
        Assert.Equal("oauth_client_credentials", cs["authenticator"]);
        Assert.Equal("id", cs["oauthclientid"]);
        Assert.Equal("s=;x", cs["oauthclientsecret"]);
        Assert.Equal("https://idp.example/token", cs["oauthtokenrequesturl"]);
        Assert.Equal("session:role:R", cs["oauthscope"]);
    }

    [Fact]
    public void Inline_private_key_replaces_the_key_file()
    {
        const string pem = "-----BEGIN PRIVATE KEY-----\nMIIabc=\n-----END PRIVATE KEY-----\n";
        var cs = Build(Config(("user", "u"), ("private_key", pem)));
        Assert.Equal("snowflake_jwt", cs["authenticator"]);
        Assert.Equal(pem, cs["private_key"]);
        Assert.False(cs.ContainsKey("private_key_file"));
    }

    [Theory]
    [InlineData("password", "auth", "auth")] // unknown shape
    [InlineData("access_token", "user", "token")] // missing token
    [InlineData("oauth_client_credentials", "oauth_client_id", "oauth_client_secret")]
    [InlineData("key_pair", "user", "private_key_path")] // neither key form
    [InlineData("oauth", "private_key_path", "does not apply")] // another shape's key
    public async Task A_wrong_credential_is_a_validation_error_naming_the_key(string auth, string given, string named)
    {
        var config = Config((given, "v"), ("auth", auth));
        var result = await new SnowflakeConnector().ValidateAsync(config, CancellationToken.None);
        Assert.Contains(result.Errors, e => e.Contains(named, StringComparison.Ordinal));
        var ex = Assert.Throws<PzConnectorException>(() => SnowflakeConnector.BuildConnectionString(config));
        Assert.False(ex.IsTransient);
    }

    [Theory]
    [InlineData(null, false)]
    [InlineData("oauth_scope", true)]
    [InlineData("role", true)]
    public void Client_credentials_need_a_scope_or_a_role(string? given, bool valid)
    {
        var config = Config(("auth", "oauth_client_credentials"), ("oauth_client_id", "id"),
            ("oauth_client_secret", "s"), ("oauth_token_url", "https://idp.example/token"), (given ?? "role", given is null ? null : "R"));
        Assert.Equal(valid, SfAuth.Validate(config).Count == 0);
    }

    [Fact]
    public void Both_key_forms_are_refused() =>
        Assert.Contains(SfAuth.Validate(Config(("user", "u"), ("private_key", "k"), ("private_key_path", "p"))),
            e => e.Contains("exactly one", StringComparison.Ordinal));

    [Theory]
    [InlineData("http://idp.example/token")]
    [InlineData("idp.example/token")]
    public void Token_url_must_be_https(string url) =>
        Assert.Contains(SfAuth.Validate(Config(("auth", "oauth_client_credentials"), ("oauth_client_id", "id"),
            ("oauth_client_secret", "sekret"), ("oauth_token_url", url))),
            e => e.Contains("https", StringComparison.Ordinal) && !e.Contains("sekret", StringComparison.Ordinal));
}
