# MaCcoyS Frontend

MaCcoyS only provides a web API for accessing the data. This is a separate frontend to make accessing the results much easier.


## Technical details
This frontend is build using [Dioxus](https://dioxuslabs.com/), which uses Rust to render and manage the DOM, handling any data and compiles into a WASM application. It is similar to React or VueJS.   
Another benefit of Dioxus is also the possibility to build an Electron Desktop App if necessary.

## Installation
1. Clone the repositry
2. Install rustup
3. Install Dioxus: `cargo install dioxus-cli`
4. Install WASM toolchain: `rustup target add wasm32-unknown-unknown`
5. `dx serve`

Per default the application uses `https://maccoys.cubimed.rub.de` as backend. If you want to use another one:
`env MACCOYS_BASE_URL=<BASE_URL> dx serve`, e.g. `env MACCOYS_BASE_URL=http://localhost:8080 dx serve`

## Configuration
While a WASM application has no access to any filesystem, the backend base URL is compiled into the binary via the `MACCOYS_BASE_URL` environment variable. Therefore it needs to be set during compiling.

Optional settings (e.g. Matomo) are read at runtime from `assets/config.toml`, served next to the application.

## Deployment
1. `env MACCOYS_BASE_URL=<BASE_URL> dx build --release`
2. Serve the created `dist` folder with any web server, e.g. NginX

## Development
`MACCOYS_BASE_URL=http://localhost:9999 dx serve -p maccoys-frontend`
