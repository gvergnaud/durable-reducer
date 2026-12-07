export function sliceDetached(value: string, start: number): string {
  return (" " + value.slice(start)).slice(1);
}
