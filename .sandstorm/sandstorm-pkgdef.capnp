@0xb5e145e980ad2ff0;

using Spk = import "/sandstorm/package.capnp";

const pkgdef :Spk.PackageDefinition = (
  id = "vkqtx2smk5szmnc6rh3qev2c9m533h3xg1kpm3xhw9uyr4g6m7n0",

  manifest = (
    appTitle = (defaultText = "Mail Search"),
    appVersion = 0,
    appMarketingVersion = (defaultText = "0.1.0"),

    actions = [
      ( nounPhrase = (defaultText = "mail search index"),
        command = .myCommand )
    ],
    continueCommand = .myCommand,

    metadata = (
      website = "https://example.invalid/mail-search",
      codeUrl = "https://example.invalid/mail-search",
      license = (none = void),
      categories = [],
      author = (
        contactEmail = "noreply@example.com",
        upstreamAuthor = "Mail Search contributors"
      ),
      shortDescription = (defaultText = "Mail search"),
      icons = (),
      screenshots = [],
    ),
  ),

  sourceMap = (
    searchPath = [
      (sourcePath = "."),
      (sourcePath = "/",
       hidePaths = [
         "home", "proc", "sys",
         "etc/passwd", "etc/hosts", "etc/host.conf",
         "etc/nsswitch.conf", "etc/resolv.conf"
       ])
    ]
  ),

  fileList = "sandstorm-files.list",
  alwaysInclude = [
    ".sandstorm/launcher.sh",
    ".sandstorm/runtime",
  ],

  bridgeConfig = (
    expectAppHooks = true,
    viewInfo = (
      permissions = [
        (
          name = "connect",
          title = (defaultText = "connect mail sources"),
          description = (defaultText = "grants ability to connect this index to Mail Bridge feeds")
        )
      ],
      roles = [
        (
          title = (defaultText = "owner"),
          permissions = [true],
          verbPhrase = (defaultText = "can search and connect mail"),
          description = (defaultText = "owners can search indexed mail and connect Mail Bridge feeds")
        ),
        (
          title = (defaultText = "viewer"),
          permissions = [false],
          verbPhrase = (defaultText = "can search mail"),
          description = (defaultText = "viewers can search indexed mail")
        )
      ],
    ),
  ),
);

const myCommand :Spk.Manifest.Command = (
  argv = ["/sandstorm-http-bridge", "8000", "--", "/opt/app/.sandstorm/launcher.sh"],
  environ = [
    (key = "PATH", value = "/usr/local/bin:/usr/bin:/bin"),
    (key = "SANDSTORM", value = "1"),
  ]
);
