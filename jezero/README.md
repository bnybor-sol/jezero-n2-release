# Jezero application and shared API

This Java 21 module contains the configurable MCP server, the `Backend` API and
its ServiceLoader. Follow the [reactor README](../README.md) for configuration,
provider-specific runtime classpaths, authentication, startup and verification.
The application entrypoint is `us.solkirkman.jezero.JezeroN2`; it requires
`--config <properties-file>` and exactly one backend provider at runtime.

MCP SDK 2.1.0, Jetty 12.0.41 and SLF4J 2.0.17 are used here. Database and AWS
client dependencies belong to their provider modules. All versions and common
build settings are managed by the `jezero-pom` parent.

See [LICENSE.txt](LICENSE.txt) for this module's MIT license. Third-party
dependencies retain their own licenses.
