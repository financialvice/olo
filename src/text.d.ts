declare module "*.txt" {
  const text: string;
  export default text;
}

declare module "*/reylo/dist/migrate.js" {
  export { migrate } from "reylo";
}
